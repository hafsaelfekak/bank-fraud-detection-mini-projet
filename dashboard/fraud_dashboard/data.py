"""Chargement, normalisation, filtres et indicateurs. Aucune dépendance à Streamlit."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

from . import config
from .delta_reader import DeltaTableReader

TS_COLUMNS = {
    "clean_transactions": ["event_timestamp"], "fraud_alerts": ["event_timestamp", "alert_timestamp"],
    "invalid_events": ["received_at"], "auxiliary_events": ["event_timestamp"], "threat_indicators": [],
}


@dataclass
class Dataset:
    tables: dict[str, pd.DataFrame]
    source: str                                   # "delta" | "demo"
    inventory: dict[str, dict] = field(default_factory=dict)
    signature: tuple = ()
    unified_alerts: pd.DataFrame = field(init=False)
    diagnostics: dict = field(init=False)

    def __post_init__(self):
        self.unified_alerts, self.diagnostics = build_alerts(self.tables["clean_transactions"], self.tables["fraud_alerts"], self.inventory)

    @property
    def clean(self): return self.tables["clean_transactions"]
    @property
    def alerts(self): return self.unified_alerts          # fraud_alerts + alertes reconstituées
    @property
    def alerts_table(self): return self.tables["fraud_alerts"]  # table Delta brute
    @property
    def invalid(self): return self.tables["invalid_events"]
    @property
    def threats(self): return self.tables["threat_indicators"]
    @property
    def aux(self): return self.tables["auxiliary_events"]


# ------------------------------------------------------------------ normalisation
def _as_list(value) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, np.ndarray)):
        return [str(item) for item in value]
    if isinstance(value, float) and np.isnan(value):
        return []
    return [str(value)]


def _bool(series: pd.Series) -> pd.Series:
    return series.astype("boolean").fillna(False).astype(bool)


def prepare_table(name: str, frame: pd.DataFrame) -> pd.DataFrame:
    """Types propres, colonnes manquantes ajoutées, colonnes dérivées."""
    columns = config.TABLE_COLUMNS[name]
    df = frame.copy()
    for column in columns:
        if column not in df.columns:
            df[column] = None
    for column in TS_COLUMNS[name]:
        df[column] = pd.to_datetime(df[column], utc=True, errors="coerce")
    for column in ("montant", "montant_moyen", "ml_score", "risk_score", "nombre_transactions_5min"):
        if column in df.columns:
            df[column] = pd.to_numeric(df[column], errors="coerce")
    for column in ("ml_anomaly", "changement_zone", "ip_suspecte"):
        if column in df.columns:
            df[column] = _bool(df[column])
    if "triggered_rules" in df.columns:
        df["triggered_rules"] = df["triggered_rules"].map(_as_list)
        ml_only = df["ml_anomaly"] & (df["triggered_rules"].map(len) == 0)
        df["ml_only"] = ml_only
        df["rule_tags"] = [rules + (["ML_ONLY"] if only else []) for rules, only in zip(df["triggered_rules"], ml_only)]
        df["rules_text"] = df["rule_tags"].map(lambda tags: ", ".join(tags) if tags else "—")
        df["niveau"] = df["risk_level"].map(lambda l: f"{config.LEVEL_EMOJI.get(l, '⚪')} {l}" if l else "—")
        df["is_alert"] = df["decision"].eq("BLOCK_SIMULATION")
    if name == "fraud_alerts":
        df["latency_s"] = (df["alert_timestamp"] - df["event_timestamp"]).dt.total_seconds()
    if name == "clean_transactions":
        if "_written_at" not in df.columns:
            df["_written_at"] = pd.NaT
        df["_written_at"] = pd.to_datetime(df["_written_at"], utc=True, errors="coerce")
        df["latency_write_s"] = (df["_written_at"] - df["event_timestamp"]).dt.total_seconds()
    sort_col = next((c for c in ("event_timestamp", "received_at") if c in df.columns), None)
    if sort_col:
        df = df.sort_values(sort_col).reset_index(drop=True)
    return df


def prepare_tables(raw: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    return {name: prepare_table(name, raw.get(name, pd.DataFrame(columns=cols)))
            for name, cols in config.TABLE_COLUMNS.items()}


# ------------------------------------------------------------------ alertes unifiées + diagnostic
def build_alerts(clean: pd.DataFrame, table: pd.DataFrame, inventory: dict | None = None) -> tuple[pd.DataFrame, dict]:
    """Alertes réelles : table `fraud_alerts` + alertes reconstituées depuis `clean_transactions`.

    Une transaction décidée BLOCK_SIMULATION est une alerte même si la table `fraud_alerts` ne la contient pas
    (écriture ignorée, table réinitialisée, ancienne version...). Pour ces alertes, la latence est estimée avec
    l'heure d'écriture du fichier Delta (`_written_at`), au lieu de l'horodatage exact d'émission de l'alerte.
    """
    inventory = inventory or {}
    table = table.copy()
    table["latency_source"] = "Alerte Kafka (exact)"
    blocked = clean[clean["is_alert"]] if len(clean) else clean
    known = set(table["transaction_id"].dropna())
    missing = blocked[~blocked["transaction_id"].isin(known)] if len(blocked) else blocked
    derived = pd.DataFrame({
        "alert_id": "ALT-" + missing["transaction_id"].astype(str), "transaction_id": missing["transaction_id"],
        "user_id": missing["user_id"], "risk_level": missing["risk_level"], "risk_score": missing["risk_score"],
        "ml_score": missing["ml_score"], "triggered_rules": missing["triggered_rules"], "ml_anomaly": missing["ml_anomaly"],
        "decision": missing["decision"], "event_timestamp": missing["event_timestamp"],
        "alert_timestamp": missing["_written_at"], "dt": missing["dt"],
    }) if len(missing) else pd.DataFrame(columns=config.TABLE_COLUMNS["fraud_alerts"])
    if len(derived):
        derived = prepare_table("fraud_alerts", derived)
        derived["latency_source"] = "Écriture Delta (estimée)"
        unified = pd.concat([table, derived], ignore_index=True) if len(table) else derived
        unified = unified.sort_values("event_timestamp").reset_index(drop=True)
    else:
        unified = table
    clean_batch = (inventory.get("clean_transactions") or {}).get("last_batch")
    alerts_batch = (inventory.get("fraud_alerts") or {}).get("last_batch")
    diag = {
        "clean_alerts": len(blocked), "table_alerts": len(known), "reconstituted": len(derived),
        "clean_last_batch": clean_batch, "alerts_last_batch": alerts_batch,
        "out_of_sync": len(derived) > 0,
        "read_errors": (inventory.get("fraud_alerts") or {}).get("errors", []),
    }
    return unified, diag


# ------------------------------------------------------------------ dépôt Delta
class DeltaRepository:
    """Les 5 tables Delta du projet ; recharge seulement si un nouveau commit est apparu."""

    def __init__(self, delta_dir: str | Path):
        self.delta_dir = Path(delta_dir)
        self.readers = {name: DeltaTableReader(self.delta_dir / name, cols) for name, cols in config.TABLE_COLUMNS.items()}
        self._cached: Dataset | None = None

    def available(self) -> bool:
        return any(reader.exists for reader in self.readers.values())

    def dataset(self) -> Dataset:
        changed = [reader.refresh() for reader in self.readers.values()]
        signature = tuple(reader.version for reader in self.readers.values())
        if self._cached is None or any(changed) or self._cached.signature != signature:
            raw = {name: reader.read() for name, reader in self.readers.items()}
            inventory = {name: reader.inventory() for name, reader in self.readers.items()}
            self._cached = Dataset(prepare_tables(raw), "delta", inventory, signature)
        return self._cached


# ------------------------------------------------------------------ filtres
@dataclass
class View:
    clean: pd.DataFrame
    alerts: pd.DataFrame
    invalid: pd.DataFrame
    aux: pd.DataFrame
    reference_time: pd.Timestamp | None


def to_local(series: pd.Series, tz: str) -> pd.Series:
    """Horodatages UTC -> heure locale sans fuseau (pour les graphiques)."""
    return series.dt.tz_convert(tz).dt.tz_localize(None)


def apply_filters(ds: Dataset, window_minutes: int | None, levels: list[str], tags: list[str], user_query: str) -> View:
    clean, alerts, invalid, aux = ds.clean, ds.alerts, ds.invalid, ds.aux
    candidates = [s.max() for s in (clean["event_timestamp"], alerts["event_timestamp"]) if s.notna().any()]
    ref = max(candidates) if candidates else None
    if window_minutes and ref is not None:
        cutoff = ref - pd.Timedelta(minutes=window_minutes)
        clean, alerts = clean[clean["event_timestamp"] >= cutoff], alerts[alerts["event_timestamp"] >= cutoff]
        invalid = invalid[invalid["received_at"] >= cutoff]
        aux = aux[aux["event_timestamp"] >= cutoff]

    def narrow(df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return df
        if levels and set(levels) != set(config.LEVEL_ORDER):
            df = df[df["risk_level"].isin(levels)]
        if tags and set(tags) != set(config.RULE_TAGS + ["AUCUNE"]):
            wanted = set(tags)
            df = df[df["rule_tags"].map(lambda t: bool(wanted & set(t)) or (not t and "AUCUNE" in wanted))]
        if user_query.strip():
            df = df[df["user_id"].astype(str).str.contains(user_query.strip(), case=False, na=False)]
        return df

    return View(narrow(clean), narrow(alerts), invalid, aux, ref)


# ------------------------------------------------------------------ indicateurs
def latency_stats(alerts: pd.DataFrame) -> dict[str, float | None]:
    values = alerts["latency_s"].dropna() if "latency_s" in alerts else pd.Series(dtype=float)
    if values.empty:
        return {"count": 0, "min": None, "median": None, "p95": None, "max": None}
    return {"count": int(values.size), "min": float(values.min()), "median": float(values.median()),
            "p95": float(values.quantile(0.95)), "max": float(values.max())}


def kpis(view: View) -> dict:
    n_tx, n_alerts = len(view.clean), int(view.clean["is_alert"].sum()) if len(view.clean) else 0
    return {
        "transactions": n_tx,
        "alerts": n_alerts,
        "alert_rate": n_alerts / n_tx if n_tx else 0.0,
        "critical": int((view.clean["risk_level"] == "CRITICAL").sum()) if n_tx else 0,
        "avg_risk": float(view.clean["risk_score"].mean()) if n_tx else 0.0,
        "blocked_amount": float(view.clean.loc[view.clean["is_alert"], "montant"].sum()) if n_tx else 0.0,
        "invalid": len(view.invalid),
        "latency": latency_stats(view.alerts),
    }


def pipeline_status(ds: Dataset, now: pd.Timestamp | None = None) -> tuple[str, str]:
    """(état, détail) : actif / inactif / sans données / démonstration."""
    if ds.source == "demo":
        return "demo", "données synthétiques"
    latest = ds.clean["event_timestamp"].max() if len(ds.clean) else pd.NaT
    if pd.isna(latest):
        return "empty", "Aucune transaction dans Delta pour l'instant"
    lag = ((now or pd.Timestamp.now(tz="UTC")) - latest).total_seconds()
    if lag <= config.ACTIVE_LAG_S:
        return "live", f"Dernière transaction il y a {int(max(lag, 0))} s"
    minutes = lag / 60
    return "idle", f"Aucune transaction depuis {minutes:.0f} min" if minutes < 120 else f"Dernière transaction il y a {minutes / 60:.1f} h"
