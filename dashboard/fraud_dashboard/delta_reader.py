"""Lecteur Delta Lake minimal, sans Spark ni JVM.

Une table Delta est un dossier de fichiers Parquet plus un journal `_delta_log/` (JSON) qui dit
quels fichiers sont actifs (actions `add` / `remove`). Ce lecteur rejoue ce journal, lit seulement
les fichiers actifs avec pyarrow et ajoute les colonnes de partition (`risk_level`, `dt`), qui ne
sont pas stockées dans les fichiers. Il est incrémental : à chaque rafraîchissement, seuls les
nouveaux commits et les nouveaux fichiers sont lus, ce qui garde le dashboard fluide.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from urllib.parse import unquote

import pandas as pd
import pyarrow.parquet as pq

_COMMIT_RE = re.compile(r"^(\d{20})\.json$")


class DeltaTableReader:
    def __init__(self, path: str | Path, columns: list[str] | None = None):
        self.path = Path(path)
        self.log_dir = self.path / "_delta_log"
        self.columns = list(columns or [])
        self._files: dict[str, dict] = {}        # chemin relatif -> action `add` active
        self._frames: dict[str, pd.DataFrame] = {}  # cache : un DataFrame par fichier déjà lu
        self.version = -1
        self.txn: dict[str, int] = {}            # appId -> dernier txnVersion (= numéro de batch Spark)
        self.errors: list[str] = []              # fichiers illisibles (affichés dans le diagnostic)

    # ---------------------------------------------------------------- journal
    @property
    def exists(self) -> bool:
        return self.log_dir.is_dir() and bool(self._commit_versions())

    def _commit_versions(self) -> list[int]:
        try:
            return sorted(int(m.group(1)) for p in self.log_dir.iterdir() if (m := _COMMIT_RE.match(p.name)))
        except OSError:
            return []

    def _load_checkpoint(self) -> None:
        """Repart du dernier checkpoint quand les anciens commits JSON ont été nettoyés."""
        marker = self.log_dir / "_last_checkpoint"
        if not marker.is_file():
            return
        info = json.loads(marker.read_text(encoding="utf-8"))
        version, parts = int(info["version"]), info.get("parts")
        names = ([f"{version:020d}.checkpoint.parquet"] if not parts else
                 [f"{version:020d}.checkpoint.{i:010d}.{parts:010d}.parquet" for i in range(1, int(parts) + 1)])
        for name in names:
            for add in pq.read_table(self.log_dir / name, columns=["add"]).column("add").to_pylist():
                if add:
                    values = add.get("partitionValues")
                    add["partitionValues"] = dict(values) if isinstance(values, list) else (values or {})
                    self._files[add["path"]] = add
        self.version = version

    def refresh(self) -> bool:
        """Rejoue les nouveaux commits. Retourne True si la table a changé."""
        versions = self._commit_versions()
        if not versions:
            return False
        if self.version < 0 and versions[0] > 0:
            self._load_checkpoint()
        changed = False
        for version in versions:
            if version <= self.version:
                continue
            try:
                lines = (self.log_dir / f"{version:020d}.json").read_text(encoding="utf-8").splitlines()
                actions = [json.loads(line) for line in lines if line.strip()]
            except (OSError, json.JSONDecodeError):
                break  # commit en cours d'écriture : on réessaiera au prochain rafraîchissement
            for action in actions:
                if "add" in action:
                    self._files[action["add"]["path"]] = action["add"]
                elif "remove" in action:
                    removed = action["remove"]["path"]
                    self._files.pop(removed, None)
                    self._frames.pop(removed, None)
                elif "txn" in action:
                    self.txn[action["txn"]["appId"]] = int(action["txn"]["version"])
            self.version = version
            changed = True
        return changed

    # ---------------------------------------------------------------- lecture
    def _resolve(self, relative: str) -> Path:
        relative = unquote(relative)
        if relative.startswith("file:"):
            relative = relative[len("file:"):].lstrip("/") if re.match(r"file:/+[A-Za-z]:", relative) else relative[len("file:"):]
        candidate = Path(relative)
        return candidate if candidate.is_absolute() else self.path / candidate

    def read(self) -> pd.DataFrame:
        """Contenu courant de la table (fichiers actifs uniquement)."""
        self.refresh()
        frames, errors = [], []
        for relative, add in list(self._files.items()):
            frame = self._frames.get(relative)
            if frame is None:
                try:
                    frame = pq.ParquetFile(self._resolve(relative)).read().to_pandas()
                except Exception as exc:  # fichier supprimé (VACUUM) ou illisible : signalé, jamais avalé
                    errors.append(f"{relative} : {type(exc).__name__}: {str(exc)[:120]}")
                    continue
                for column, value in (add.get("partitionValues") or {}).items():
                    frame[column] = value
                # Heure d'écriture du fichier par le pipeline (commit du micro-batch) : sert à estimer
                # la latence événement -> écriture de CHAQUE transaction.
                frame["_written_at"] = pd.to_datetime(add.get("modificationTime"), unit="ms", utc=True) if add.get("modificationTime") else pd.NaT
                self._frames[relative] = frame
            frames.append(frame)
        self.errors = errors
        if not frames:
            return pd.DataFrame(columns=self.columns)
        frames = [f for f in frames if not f.empty] or frames[:1]
        return pd.concat(frames, ignore_index=True)

    # ---------------------------------------------------------------- inventaire
    def inventory(self) -> dict:
        """Version, nombre de fichiers, lignes (statistiques Delta), taille et dernière écriture."""
        self.refresh()
        rows, size, modified = 0, 0, 0
        for add in self._files.values():
            size += int(add.get("size") or 0)
            modified = max(modified, int(add.get("modificationTime") or 0))
            stats = add.get("stats")
            if stats:
                try:
                    rows += int(json.loads(stats).get("numRecords") or 0)
                except (ValueError, TypeError):
                    pass
        return {
            "version": self.version, "files": len(self._files), "rows": rows, "bytes": size,
            "last_batch": max(self.txn.values()) if self.txn else None, "errors": list(self.errors),
            "last_write": pd.to_datetime(modified, unit="ms", utc=True) if modified else pd.NaT,
        }

    def partition_summary(self) -> pd.DataFrame:
        """Une ligne par partition (risk_level / dt) : fichiers, lignes, taille."""
        self.refresh()
        records = []
        for add in self._files.values():
            record = dict(add.get("partitionValues") or {})
            record["fichiers"], record["taille_ko"] = 1, round(int(add.get("size") or 0) / 1024, 1)
            try:
                record["lignes"] = int(json.loads(add.get("stats") or "{}").get("numRecords") or 0)
            except (ValueError, TypeError):
                record["lignes"] = 0
            records.append(record)
        if not records:
            return pd.DataFrame()
        frame = pd.DataFrame(records)
        keys = [c for c in frame.columns if c not in {"fichiers", "taille_ko", "lignes"}]
        return frame.groupby(keys, dropna=False, as_index=False).sum(numeric_only=True) if keys else frame
