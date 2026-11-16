"""Valeurs par défaut du projet, surchargeables par variables d'environnement."""

from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def env(name: str, default: str) -> str:
    return os.getenv(name, default)


BOOTSTRAP_SERVERS = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TRANSACTION_TOPIC = "financial-transactions"
NETWORK_TOPIC = "network-flows"
SECURITY_TOPIC = "security-logs"
THREAT_TOPIC = "threat-intel"
ALERT_TOPIC = "security-alerts"
INPUT_TOPICS = (TRANSACTION_TOPIC, NETWORK_TOPIC, SECURITY_TOPIC, THREAT_TOPIC)

DATA_DIR = Path(env("FRAUD_DATA_DIR", str(ROOT / "data")))
MODEL_PATH = Path(env("FRAUD_MODEL_PATH", str(ROOT / "models" / "isolation_forest" / "model.joblib")))
DELTA_DIR = Path(env("FRAUD_DELTA_DIR", str(ROOT / "delta")))
CHECKPOINT_DIR = Path(env("FRAUD_CHECKPOINT_DIR", str(ROOT / "checkpoints" / "fraud_stream")))

AMOUNT_THRESHOLD_MAD = 10_000.0
VELOCITY_WINDOW_SECONDS = 300
VELOCITY_SLIDE_SECONDS = 30
VELOCITY_THRESHOLD = 3
GEO_WINDOW_SECONDS = 900
WATERMARK_DELAY_SECONDS = int(env("FRAUD_WATERMARK_DELAY_SECONDS", "120"))
HIGH_RISK_THRESHOLD = 0.75
CRITICAL_RISK_THRESHOLD = 0.95
VELOCITY_RULE_SCORE = 0.85
GEO_RULE_SCORE = 0.80
THREAT_RULE_SCORE = 0.75
AMOUNT_RULE_SCORE = 0.99
