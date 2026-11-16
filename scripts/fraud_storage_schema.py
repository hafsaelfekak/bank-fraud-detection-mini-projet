"""Initialise les tables Delta persistantes et leurs chemins locaux."""

from __future__ import annotations

import argparse
from pathlib import Path

from config import settings


TABLES = {
    "clean_transactions": """transaction_id STRING, user_id STRING, montant DOUBLE, devise STRING,
        lieu STRING, terminal_type STRING, ip_address STRING, event_timestamp TIMESTAMP,
        profile_zone STRING, montant_moyen DOUBLE, nombre_transactions_5min INT,
        changement_zone BOOLEAN, ip_suspecte BOOLEAN, ml_score DOUBLE, ml_anomaly BOOLEAN,
        risk_score DOUBLE, risk_level STRING, triggered_rules ARRAY<STRING>, decision STRING, dt STRING""",
    "fraud_alerts": """alert_id STRING, transaction_id STRING, user_id STRING, risk_level STRING,
        risk_score DOUBLE, ml_score DOUBLE, triggered_rules ARRAY<STRING>, ml_anomaly BOOLEAN, decision STRING,
        event_timestamp TIMESTAMP, alert_timestamp TIMESTAMP, dt STRING""",
    "invalid_events": """topic STRING, raw_value STRING, error_reason STRING, received_at TIMESTAMP, dt STRING""",
    "threat_indicators": """ip_address STRING, threat_type STRING, severity STRING, source STRING,
        observed_at STRING, dt STRING""",
    "auxiliary_events": """topic STRING, raw_value STRING, event_timestamp TIMESTAMP, dt STRING""",
}
# Champs publiés dans security-alerts (source unique : utilisée par le streaming et les tests).
ALERT_FIELDS = (
    "alert_id", "transaction_id", "user_id", "risk_level", "risk_score", "ml_score",
    "triggered_rules", "ml_anomaly", "decision", "event_timestamp", "alert_timestamp",
)
PARTITIONS = {
    "clean_transactions": "risk_level, dt",
    "fraud_alerts": "risk_level, dt",
    "invalid_events": "dt",
    "threat_indicators": "dt",
    "auxiliary_events": "dt",
}


def table_columns(table: str) -> list[str]:
    """Noms des colonnes d'une table, lus dans son DDL (utile aux tests et à la documentation)."""
    return [part.split()[0] for part in TABLES[table].replace("\n", " ").split(",") if part.strip()]


def initialize(spark, base_dir: Path = settings.DELTA_DIR) -> None:
    for table, schema in TABLES.items():
        path = (base_dir / table).resolve().as_posix()
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({schema}) USING DELTA PARTITIONED BY ({PARTITIONS[table]}) LOCATION '{path}'")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--delta-dir", type=Path, default=settings.DELTA_DIR)
    args = parser.parse_args()
    try:
        from scripts.spark_runtime import pin_pyspark_runtime
        spark_version = pin_pyspark_runtime()
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise SystemExit("Installez les dépendances Python avant de créer les tables Delta.") from exc
    builder = (SparkSession.builder.appName("fraud-storage-schema")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        initialize(spark, args.delta_dir)
        print(f"Tables Delta initialisées sous {args.delta_dir.resolve()} avec Spark {spark_version}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
