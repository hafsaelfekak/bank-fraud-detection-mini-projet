"""Spécification exécutable (miroir Python) des règles métier et de la politique de décision.

Le streaming Spark applique les mêmes règles avec des expressions de colonnes (fenêtres, lag,
jointures) ; il ne réutilise pas ces fonctions. Les seuils et planchers de score viennent des
deux côtés de config/settings.py, ce qui évite toute divergence de valeurs. Ces fonctions servent
de référence testable (tests/test_fraud_rules.py) et de documentation des règles.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from config import settings

AMOUNT_THRESHOLD_MAD = settings.AMOUNT_THRESHOLD_MAD
VELOCITY_WINDOW_SECONDS = settings.VELOCITY_WINDOW_SECONDS
VELOCITY_THRESHOLD = settings.VELOCITY_THRESHOLD
GEO_WINDOW_SECONDS = settings.GEO_WINDOW_SECONDS


def parse_timestamp(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def validate_transaction(event: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    for field in ("transaction_id", "user_id", "devise", "lieu", "terminal_type", "ip_address", "timestamp"):
        if event.get(field) in (None, ""):
            errors.append(f"missing_{field}")
    try:
        amount = float(event.get("montant"))
        if amount <= 0:
            errors.append("montant_must_be_positive")
    except (TypeError, ValueError):
        errors.append("invalid_montant")
    if event.get("timestamp") not in (None, ""):
        try:
            parse_timestamp(event["timestamp"])
        except (TypeError, ValueError):
            errors.append("invalid_timestamp")
    return errors


def detect_rules(
    event: dict[str, Any],
    previous_transactions: list[dict[str, Any]] | None = None,
    suspicious_ip: bool = False,
) -> list[str]:
    """Retourne les règles actives pour un événement, en event-time UTC."""
    previous_transactions = previous_transactions or []
    current_time = parse_timestamp(event["timestamp"])
    rules: list[str] = []
    if float(event["montant"]) > AMOUNT_THRESHOLD_MAD:
        rules.append("HIGH_AMOUNT")

    recent_velocity = [
        tx for tx in previous_transactions
        if tx.get("user_id") == event.get("user_id")
        and 0 <= (current_time - parse_timestamp(tx["timestamp"])).total_seconds() <= VELOCITY_WINDOW_SECONDS
    ]
    if len(recent_velocity) + 1 > VELOCITY_THRESHOLD:
        rules.append("VELOCITY")

    for tx in previous_transactions:
        if tx.get("user_id") != event.get("user_id"):
            continue
        elapsed = (current_time - parse_timestamp(tx["timestamp"])).total_seconds()
        if tx.get("lieu") != event.get("lieu") and 0 <= elapsed < GEO_WINDOW_SECONDS:
            rules.append("GEO_INCONSISTENCY")
            break
    if suspicious_ip:
        rules.append("SUSPICIOUS_IP")
    return rules


def decide_risk(rules: list[str], ml_score: float = 0.0, ml_anomaly: bool = False) -> tuple[float, str, str]:
    """Combine des règles interprétables et le score d'anomalie (0..1).

    Un exemple signalé anormal par le modèle (score >= seuil appris sur la validation)
    atteint au moins le niveau HIGH, comme dans le streaming.
    """
    score = max(0.05, min(1.0, float(ml_score)))
    if "HIGH_AMOUNT" in rules:
        score = max(score, settings.AMOUNT_RULE_SCORE)
    if "VELOCITY" in rules:
        score = max(score, settings.VELOCITY_RULE_SCORE)
    if "GEO_INCONSISTENCY" in rules:
        score = max(score, settings.GEO_RULE_SCORE)
    if "SUSPICIOUS_IP" in rules:
        score = max(score, settings.THREAT_RULE_SCORE)
    if ml_anomaly:
        score = max(score, settings.HIGH_RISK_THRESHOLD)
    level = "CRITICAL" if score >= settings.CRITICAL_RISK_THRESHOLD else "HIGH" if score >= settings.HIGH_RISK_THRESHOLD else "MEDIUM" if score >= 0.50 else "LOW"
    decision = "BLOCK_SIMULATION" if level in {"HIGH", "CRITICAL"} else "ALLOW"
    return round(score, 4), level, decision