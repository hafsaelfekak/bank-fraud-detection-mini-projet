"""Vérifie le schéma réel des alertes et des tables Delta (sources partagées avec le streaming)."""

from pathlib import Path

from config import settings
from scripts.fraud_storage_schema import ALERT_FIELDS, PARTITIONS, TABLES, table_columns

AUDIT_FIELDS = {"alert_id", "transaction_id", "user_id", "risk_level", "risk_score",
                "triggered_rules", "decision", "event_timestamp", "alert_timestamp"}
STREAM_SOURCE = Path(__file__).resolve().parents[1] / "scripts" / "spark_fraud_detection_stream.py"


def test_alert_payload_contains_audit_fields():
    assert AUDIT_FIELDS <= set(ALERT_FIELDS)


def test_alert_payload_fields_exist_in_fraud_alerts_table():
    assert set(ALERT_FIELDS) <= set(table_columns("fraud_alerts"))


def test_streaming_publishes_alert_fields_from_shared_definition():
    assert "ALERT_FIELDS" in STREAM_SOURCE.read_text(encoding="utf-8")


def test_delta_tables_are_partitioned_by_risk_level_and_date():
    for table in ("clean_transactions", "fraud_alerts"):
        assert PARTITIONS[table] == "risk_level, dt"
        assert {"risk_level", "dt"} <= set(table_columns(table))


def test_clean_transactions_keeps_audit_columns():
    assert {"transaction_id", "event_timestamp", "decision", "triggered_rules", "risk_score"} <= set(table_columns("clean_transactions"))
    assert "invalid_events" in TABLES


def test_five_subject_topics_are_defined():
    topics = {*settings.INPUT_TOPICS, settings.ALERT_TOPIC}
    assert topics == {"network-flows", "security-logs", "threat-intel", "financial-transactions", "security-alerts"}
