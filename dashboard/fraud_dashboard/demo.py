"""Données de démonstration synthétiques, au même format que les tables Delta du projet.

Reproduit les règles du pipeline (planchers de score, niveaux, décisions) pour que les écrans
soient réalistes sans Kafka ni Spark. Ces données ne sont JAMAIS mélangées aux vraies tables.
"""

from __future__ import annotations

import json

import numpy as np
import pandas as pd

from . import config

PROFILE_USERS = {"USR-001": ("Casablanca", 450.0), "USR-002": ("Rabat", 780.0), "USR-003": ("Marrakech", 320.0),
                 "USR-004": ("Fès", 1100.0), "USR-005": ("Tanger", 600.0)}
PLACES = ["Casablanca", "Rabat", "Marrakech", "Fès", "Tanger"]
TERMINALS = ["WEB", "POS", "MOBILE"]
BAD_IPS = ["203.0.113.66", "198.51.100.23", "192.0.2.44"]
ML_THRESHOLD = 0.674


def _risk(rules: list[str], ml: float) -> tuple[float, str, str, bool]:
    anomaly = ml >= ML_THRESHOLD
    floors = [config.RULE_FLOORS[r] for r in rules]
    floor = max(floors) if floors else (config.HIGH_RISK if anomaly else 0.05)
    score = max(ml, floor)
    level = ("CRITICAL" if score >= config.CRITICAL_RISK else "HIGH" if score >= config.HIGH_RISK
             else "MEDIUM" if score >= 0.5 else "LOW")
    return score, level, ("BLOCK_SIMULATION" if level in {"HIGH", "CRITICAL"} else "ALLOW"), anomaly


def make_demo(seed: int = 7, n_events: int = 1400, span_minutes: int = 180, now: pd.Timestamp | None = None) -> dict[str, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    now = (now or pd.Timestamp.now(tz="UTC")).floor("s") - pd.Timedelta(seconds=20)
    start = now - pd.Timedelta(minutes=span_minutes)
    counter = iter(range(1, 10**7))
    rows: list[dict] = []

    def tx(user, when, amount, place, terminal, ip, rules, ml, n5=1, geo=False, profile=True):
        score, level, decision, anomaly = _risk(rules, ml)
        zone, mean = PROFILE_USERS.get(user, (None, 500.0)) if profile else (None, 500.0)
        rows.append({
            "transaction_id": f"TXN-DEMO-{next(counter):05d}", "user_id": user, "montant": round(float(amount), 2),
            "devise": "MAD", "lieu": place, "terminal_type": terminal, "ip_address": ip, "event_timestamp": when,
            "profile_zone": zone, "montant_moyen": mean, "nombre_transactions_5min": n5, "changement_zone": geo,
            "ip_suspecte": "SUSPICIOUS_IP" in rules, "ml_score": round(float(ml), 4), "ml_anomaly": anomaly,
            "risk_score": round(score, 4), "risk_level": level, "triggered_rules": rules, "decision": decision,
            "dt": when.strftime("%Y-%m-%d"),
        })

    ip = lambda: f"196.{rng.integers(100, 230)}.{rng.integers(1, 250)}.{rng.integers(1, 250)}"
    # moments répartis sur la période, plus denses vers la fin
    offsets = np.sort(span_minutes * 60 * rng.beta(1.6, 1.0, n_events))
    for index, offset in enumerate(offsets):
        when = start + pd.Timedelta(seconds=float(offset))
        roll = rng.random()
        user = f"USR-{rng.integers(100, 520):03d}"
        place = PLACES[int(user[-3:]) % 5]
        if roll < 0.905:  # trafic normal
            ml = float(np.clip(rng.beta(2, 14) * 0.9, 0, 0.62))
            tx(user, when, min(max(rng.lognormal(np.log(350), 0.6), 20), 3000), place, rng.choice(TERMINALS), ip(), [], ml, profile=False)
        elif roll < 0.925:  # montant critique
            tx(rng.choice(list(PROFILE_USERS)), when, rng.uniform(10_001, 28_000), rng.choice(PLACES), rng.choice(TERMINALS),
               ip(), ["HIGH_AMOUNT"], rng.uniform(0.7, 0.99))
        elif roll < 0.945:  # vélocité : rafale de 4 à 6 transactions
            who = rng.choice(list(PROFILE_USERS)); zone = PROFILE_USERS[who][0]
            for k in range(int(rng.integers(4, 7))):
                tx(who, when + pd.Timedelta(seconds=int(25 * k + rng.integers(0, 15))), rng.uniform(60, 900), zone, "MOBILE",
                   ip(), ["VELOCITY"] if k >= 3 else [], rng.uniform(0.35, 0.8), n5=k + 1)
        elif roll < 0.965:  # incohérence géographique
            who = rng.choice(list(PROFILE_USERS)); zone = PROFILE_USERS[who][0]
            other = rng.choice([p for p in PLACES if p != zone])
            tx(who, when, rng.uniform(80, 700), zone, "POS", ip(), [], rng.uniform(0.05, 0.4))
            tx(who, when + pd.Timedelta(minutes=float(rng.uniform(2, 12))), rng.uniform(80, 900), other, "WEB", ip(),
               ["GEO_INCONSISTENCY"], rng.uniform(0.3, 0.7), n5=2, geo=True)
        elif roll < 0.985:  # IP en Threat Intelligence
            tx(rng.choice(list(PROFILE_USERS)), when, rng.uniform(100, 2500), rng.choice(PLACES), "WEB",
               rng.choice(BAD_IPS), ["SUSPICIOUS_IP"], rng.uniform(0.3, 0.8))
        else:  # anomalie signalée par le modèle seul
            tx(user, when, rng.uniform(3_000, 9_500), place, rng.choice(TERMINALS), ip(), [], rng.uniform(0.68, 0.92), profile=False)

    clean = pd.DataFrame(rows).sort_values("event_timestamp").reset_index(drop=True)
    clean = clean[clean["event_timestamp"] <= now].reset_index(drop=True)

    flagged = clean[clean["decision"] == "BLOCK_SIMULATION"]
    latency = np.clip(rng.lognormal(np.log(13), 0.38, len(flagged)), 5.5, 45)
    alerts = pd.DataFrame({
        "alert_id": "ALT-" + flagged["transaction_id"], "transaction_id": flagged["transaction_id"],
        "user_id": flagged["user_id"], "risk_level": flagged["risk_level"], "risk_score": flagged["risk_score"],
        "ml_score": flagged["ml_score"], "triggered_rules": flagged["triggered_rules"], "ml_anomaly": flagged["ml_anomaly"],
        "decision": flagged["decision"], "event_timestamp": flagged["event_timestamp"],
        "alert_timestamp": flagged["event_timestamp"] + pd.to_timedelta(latency, unit="s"), "dt": flagged["dt"],
    }).reset_index(drop=True)
    alerts = alerts[alerts["alert_timestamp"] <= now + pd.Timedelta(seconds=20)].reset_index(drop=True)

    # Heure d'écriture Delta de chaque transaction : après l'alerte pour les alertes, après le micro-batch sinon.
    alert_time = dict(zip(alerts["transaction_id"], alerts["alert_timestamp"]))
    batch_latency = np.clip(rng.lognormal(np.log(11), 0.4, len(clean)), 4, 40)
    written = []
    for tid, event, lat in zip(clean["transaction_id"], clean["event_timestamp"], batch_latency):
        written.append(alert_time[tid] + pd.Timedelta(seconds=float(rng.uniform(1.5, 4))) if tid in alert_time else event + pd.Timedelta(seconds=float(lat) + 2))
    clean["_written_at"] = pd.to_datetime(written, utc=True)

    reasons = ["missing_required_field_or_invalid_amount_or_timestamp"] * 3 + ["event_time_older_than_2_minute_watermark"] * 2
    bad_raw = ['{"transaction_id": "TXN-INVALID", "montant": ', "pas du json", "{}",
               json.dumps({"transaction_id": "TXN-LATE-1", "user_id": "USR-005", "montant": 180.0, "devise": "MAD",
                           "lieu": "Tanger", "terminal_type": "WEB", "ip_address": "196.200.45.12", "timestamp": "2026-11-14T09:40:00Z"})]
    n_bad = 22
    invalid = pd.DataFrame({
        "topic": config.TOPICS["transactions"], "raw_value": [bad_raw[i % len(bad_raw)] for i in range(n_bad)],
        "error_reason": [reasons[i % len(reasons)] for i in range(n_bad)],
        "received_at": [start + pd.Timedelta(seconds=float(s)) for s in np.sort(rng.uniform(0, span_minutes * 60, n_bad))],
    })
    invalid["dt"] = invalid["received_at"].dt.strftime("%Y-%m-%d")

    threats = pd.DataFrame({
        "ip_address": BAD_IPS + ["203.0.113.9", "198.51.100.200"],
        "threat_type": ["synthetic_test_indicator", "synthetic_test_indicator", "botnet", "carding", "proxy_abuse"],
        "severity": ["high", "medium", "high", "high", "medium"], "source": ["project_demo", "project_demo", "threat-intel", "threat-intel", "threat-intel"],
        "observed_at": [(now - pd.Timedelta(minutes=int(m))).strftime("%Y-%m-%dT%H:%M:%SZ") for m in (170, 170, 95, 40, 12)],
    })
    threats["dt"] = threats["observed_at"].str[:10]

    aux_n = min(len(clean), 400)
    sample = clean.sample(aux_n, random_state=seed)["event_timestamp"].reset_index(drop=True)
    aux = pd.concat([
        pd.DataFrame({"topic": config.TOPICS["network"], "raw_value": '{"bytes": 5120, "proto": "TCP"}', "event_timestamp": sample}),
        pd.DataFrame({"topic": config.TOPICS["security"], "raw_value": '{"event": "login_ok"}', "event_timestamp": sample}),
    ], ignore_index=True)
    aux["dt"] = aux["event_timestamp"].dt.strftime("%Y-%m-%d")

    return {"clean_transactions": clean, "fraud_alerts": alerts, "invalid_events": invalid,
            "threat_indicators": threats, "auxiliary_events": aux}


def demo_inventory(tables: dict[str, pd.DataFrame]) -> dict[str, dict]:
    now = pd.Timestamp.now(tz="UTC")
    return {name: {"version": 0, "files": len(frame.groupby(config.TABLE_PARTITIONS[name])) if len(frame) else 0,
                   "rows": len(frame), "bytes": int(len(frame) * 210), "last_write": now, "last_batch": len(frame) // 8, "errors": []}
            for name, frame in tables.items()}
