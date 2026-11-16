"""Chemins, seuils et palette du dashboard.

Quand le dossier `dashboard/` est placé à la racine du projet, les chemins et les seuils sont
lus dans `config/settings.py` (une seule source de vérité). Sinon des valeurs par défaut
identiques sont utilisées et le dashboard reste exécutable seul.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

DASHBOARD_DIR = Path(__file__).resolve().parents[1]
PROJECT_ROOT = DASHBOARD_DIR.parent

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
try:
    from config import settings as _settings  # config/settings.py du projet
    if not hasattr(_settings, "AMOUNT_THRESHOLD_MAD"):
        _settings = None
except Exception:  # dashboard utilisé hors du projet
    _settings = None


def _get(name: str, default):
    return getattr(_settings, name, default)


DELTA_DIR = Path(os.getenv("FRAUD_DELTA_DIR", str(_get("DELTA_DIR", PROJECT_ROOT / "delta"))))
MODEL_METRICS_PATH = Path(os.getenv(
    "FRAUD_MODEL_METRICS_PATH", str(PROJECT_ROOT / "models" / "isolation_forest" / "model.metrics.json")))
MODEL_PATH = Path(_get("MODEL_PATH", PROJECT_ROOT / "models" / "isolation_forest" / "model.joblib"))
CHECKPOINT_DIR = Path(_get("CHECKPOINT_DIR", PROJECT_ROOT / "checkpoints" / "fraud_stream"))

# --- Seuils métier (mêmes valeurs que config/settings.py) ---
AMOUNT_THRESHOLD = float(_get("AMOUNT_THRESHOLD_MAD", 10_000.0))
VELOCITY_WINDOW_S = int(_get("VELOCITY_WINDOW_SECONDS", 300))
VELOCITY_SLIDE_S = int(_get("VELOCITY_SLIDE_SECONDS", 30))
VELOCITY_THRESHOLD = int(_get("VELOCITY_THRESHOLD", 3))
GEO_WINDOW_S = int(_get("GEO_WINDOW_SECONDS", 900))
WATERMARK_S = int(_get("WATERMARK_DELAY_SECONDS", 120))
HIGH_RISK = float(_get("HIGH_RISK_THRESHOLD", 0.75))
CRITICAL_RISK = float(_get("CRITICAL_RISK_THRESHOLD", 0.95))
RULE_FLOORS = {
    "HIGH_AMOUNT": float(_get("AMOUNT_RULE_SCORE", 0.99)),
    "VELOCITY": float(_get("VELOCITY_RULE_SCORE", 0.85)),
    "GEO_INCONSISTENCY": float(_get("GEO_RULE_SCORE", 0.80)),
    "SUSPICIOUS_IP": float(_get("THREAT_RULE_SCORE", 0.75)),
}
TOPICS = {
    "transactions": _get("TRANSACTION_TOPIC", "financial-transactions"),
    "network": _get("NETWORK_TOPIC", "network-flows"),
    "security": _get("SECURITY_TOPIC", "security-logs"),
    "threat": _get("THREAT_TOPIC", "threat-intel"),
    "alerts": _get("ALERT_TOPIC", "security-alerts"),
}
LATENCY_TARGET_S = 1.0  # « scoring en sous-seconde » (sujet)

# --- Présentation ---
LEVEL_ORDER = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]
LEVEL_COLORS = {"LOW": "#2E9E6B", "MEDIUM": "#E3A008", "HIGH": "#F2711C", "CRITICAL": "#C81E3C"}
LEVEL_EMOJI = {"LOW": "🟢", "MEDIUM": "🟡", "HIGH": "🟠", "CRITICAL": "🔴"}
RULE_LABELS = {
    "HIGH_AMOUNT": "Montant critique",
    "VELOCITY": "Vélocité",
    "GEO_INCONSISTENCY": "Incohérence géographique",
    "SUSPICIOUS_IP": "IP suspecte (Threat Intel)",
    "ML_ONLY": "Modèle seul (Isolation Forest)",
}
RULE_TAGS = list(RULE_LABELS)
ACTIVE_LAG_S = 120  # au-delà, le pipeline est considéré à l'arrêt

TABLE_COLUMNS = {
    "clean_transactions": ["transaction_id", "user_id", "montant", "devise", "lieu", "terminal_type", "ip_address",
                           "event_timestamp", "profile_zone", "montant_moyen", "nombre_transactions_5min",
                           "changement_zone", "ip_suspecte", "ml_score", "ml_anomaly", "risk_score", "risk_level",
                           "triggered_rules", "decision", "dt"],
    "fraud_alerts": ["alert_id", "transaction_id", "user_id", "risk_level", "risk_score", "ml_score",
                     "triggered_rules", "ml_anomaly", "decision", "event_timestamp", "alert_timestamp", "dt"],
    "invalid_events": ["topic", "raw_value", "error_reason", "received_at", "dt"],
    "threat_indicators": ["ip_address", "threat_type", "severity", "source", "observed_at", "dt"],
    "auxiliary_events": ["topic", "raw_value", "event_timestamp", "dt"],
}
TABLE_PARTITIONS = {
    "clean_transactions": ["risk_level", "dt"], "fraud_alerts": ["risk_level", "dt"],
    "invalid_events": ["dt"], "threat_indicators": ["dt"], "auxiliary_events": ["dt"],
}
