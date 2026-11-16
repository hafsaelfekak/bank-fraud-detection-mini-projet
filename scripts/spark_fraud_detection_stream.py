"""Consomme Kafka, applique les règles + Isolation Forest et écrit Delta/alertes."""

from __future__ import annotations

import argparse
import logging
import time
from pathlib import Path
from datetime import timedelta

from config import settings
from scripts.fraud_storage_schema import ALERT_FIELDS, initialize
from scripts.isolation_forest_spark import isolation_forest_batch_scores

LOG = logging.getLogger("fraud-stream")


class ReloadableFrame:
    """DataFrame Spark en cache, rechargé seulement si le fichier source a changé.

    Garde le croisement « dynamique » avec les profils et la Threat Intelligence
    (une modification du fichier est prise en compte au micro-batch suivant)
    sans relire le JSON à chaque batch.
    """

    def __init__(self, spark, path: Path, schema: str, select):
        self._spark, self._path, self._schema, self._select = spark, path, schema, select
        self._mtime = None
        self._frame = None

    def get(self):
        mtime = self._path.stat().st_mtime_ns
        if mtime != self._mtime:
            previous = self._frame
            frame = (self._spark.read.schema(self._schema).option("multiLine", "true")
                     .json(str(self._path)).select(*self._select).cache())
            frame.count()  # matérialise le cache
            self._frame, self._mtime = frame, mtime
            if previous is not None:
                previous.unpersist()
                LOG.info("Fichier rechargé : %s", self._path.name)
        return self._frame

    def unpersist(self) -> None:
        if self._frame is not None:
            self._frame.unpersist()


def write_delta(
    df,
    table: str,
    path: str,
    partitions: list[str],
    batch_id: int,
    app_id: str
) -> None:
    started = time.perf_counter()

    # coalesce(1) : micro-volumes, une seule tâche d'écriture suffit
    writer = (
        df.coalesce(1).write.format("delta")
        .mode("append")
        .option("txnAppId", f"{app_id}:{table}")
        .option("txnVersion", batch_id)
        .option("mergeSchema", "true")
    )

    if partitions:
        writer = writer.partitionBy(*partitions)

    writer.save(path)

    LOG.info("microbatch=%d écriture_delta table=%s %.1fs", batch_id, table, time.perf_counter() - started)


def _process_batch(
    batch,
    batch_id: int,
    spark,
    model_payload: dict,
    bootstrap: str,
    delta_dir: Path,
    delta_app_id: str,
    profiles_df,
    threat_seed_df,
    deferred: list
) -> None:
    """Traite un micro-batch avec les profils et indicateurs préchargés.

    `deferred` reçoit les écritures d'audit non nécessaires à l'alerte ; elles
    sont exécutées par process_batch après la publication Kafka.
    """

    from pyspark.sql import Window
    from pyspark.sql import functions as F

    t0 = time.perf_counter()

    def stage(name: str) -> None:
        LOG.info("microbatch=%d étape=%s t=%.1fs", batch_id, name, time.perf_counter() - t0)

    if batch.isEmpty():
        return

    paths = {
        name: (delta_dir / name).resolve().as_posix()
        for name in (
            "clean_transactions",
            "fraud_alerts",
            "invalid_events",
            "threat_indicators",
            "auxiliary_events"
        )
    }

    now = F.current_timestamp()
    raw = batch.select(
        "topic",
        F.col("value").cast("string").alias("raw_value"),
        "timestamp"
    )

    model_threshold = float(model_payload["threshold"])

    # 1. Threat Intelligence reçue depuis Kafka
    threat_schema = (
        "ip_address STRING, threat_type STRING, severity STRING, "
        "source STRING, observed_at STRING"
    )

    threat_rows = (
        raw.filter(F.col("topic") == settings.THREAT_TOPIC)
        .withColumn("data", F.from_json("raw_value", threat_schema))
        .select("data.*")
    )

    if not threat_rows.isEmpty():
        threat_rows = (
            threat_rows
            .withColumn(
                "dt",
                F.to_date(
                    F.coalesce(F.to_timestamp("observed_at"), now)
                ).cast("string")
            )
        )

        write_delta(
            threat_rows,
            "threat_indicators",
            paths["threat_indicators"],
            ["dt"],
            batch_id,
            delta_app_id
        )

    # 2. Événements réseau et sécurité
    auxiliary = raw.filter(
        F.col("topic").isin(
            settings.NETWORK_TOPIC,
            settings.SECURITY_TOPIC
        )
    )

    if not auxiliary.isEmpty():
        auxiliary = (
            auxiliary
            .withColumn(
                "event_timestamp",
                F.to_timestamp(
                    F.get_json_object("raw_value", "$.timestamp")
                )
            )
            .withColumn(
                "dt",
                F.to_date(
                    F.coalesce(F.col("event_timestamp"), now)
                ).cast("string")
            )
        )

        # Audit seul : écrit après la publication des alertes (voir process_batch)
        aux_audit = auxiliary.select(
            "topic",
            "raw_value",
            "event_timestamp",
            "dt"
        )

        deferred.append(lambda: write_delta(
            aux_audit,
            "auxiliary_events",
            paths["auxiliary_events"],
            ["dt"],
            batch_id,
            delta_app_id
        ))

    stage("menaces")

    # 3. Extraction des transactions
    transaction_schema = (
        "transaction_id STRING, user_id STRING, montant DOUBLE, "
        "devise STRING, lieu STRING, terminal_type STRING, "
        "ip_address STRING, timestamp STRING"
    )

    transactions = (
        raw.filter(F.col("topic") == settings.TRANSACTION_TOPIC)
        .withColumn("data", F.from_json("raw_value", transaction_schema))
        .select("raw_value", "data.*")
        .withColumn("event_timestamp", F.to_timestamp("timestamp"))
    )

    if transactions.isEmpty():
        return

    # 4. Validation des transactions
    required = [
        "transaction_id",
        "user_id",
        "devise",
        "lieu",
        "terminal_type",
        "ip_address",
        "event_timestamp"
    ]

    invalid_condition = (
        F.col("montant").isNull()
        | (F.col("montant") <= 0)
    )

    for field in required:
        invalid_condition = invalid_condition | F.col(field).isNull()

    invalid = transactions.filter(invalid_condition).select(
        F.lit(settings.TRANSACTION_TOPIC).alias("topic"),
        "raw_value",
        F.lit(
            "missing_required_field_or_invalid_amount_or_timestamp"
        ).alias("error_reason"),
        now.alias("received_at"),
        F.to_date(now).cast("string").alias("dt")
    )

    invalid_frames = [invalid]

    def persist_invalid() -> None:
        combined_invalid = invalid_frames[0]

        for frame in invalid_frames[1:]:
            combined_invalid = combined_invalid.unionByName(frame)

        if not combined_invalid.isEmpty():
            write_delta(
                combined_invalid,
                "invalid_events",
                paths["invalid_events"],
                ["dt"],
                batch_id,
                delta_app_id
            )

    # Dédoublonnage seulement sur les transactions valides : avant la validation, tous les
    # messages mal formés partagent transaction_id = NULL et seraient fusionnés en un seul.
    valid = transactions.filter(~invalid_condition).dropDuplicates(["transaction_id"])

    if valid.isEmpty():
        persist_invalid()
        return

    # 5. Vérification de l'historique Delta
    latest_in_batch = (
        valid.agg(F.max("event_timestamp").alias("latest"))
        .first()["latest"]
    )

    history_exists = Path(paths["clean_transactions"]).exists()
    history = None
    latest_persisted = None

    if history_exists:
        history = (
            spark.read.format("delta")
            .load(paths["clean_transactions"])
        )

        latest_persisted = (
            history.agg(F.max("event_timestamp").alias("latest"))
            .first()["latest"]
        )

        if latest_persisted is not None:
            cutoff = latest_persisted - timedelta(
                seconds=settings.WATERMARK_DELAY_SECONDS
            )

            too_late = valid.filter(
                F.col("event_timestamp") < F.lit(cutoff)
            )

            if not too_late.isEmpty():
                invalid_frames.append(
                    too_late.select(
                        F.lit(settings.TRANSACTION_TOPIC).alias("topic"),
                        "raw_value",
                        F.lit(
                            "event_time_older_than_2_minute_watermark"
                        ).alias("error_reason"),
                        now.alias("received_at"),
                        F.to_date(now).cast("string").alias("dt")
                    )
                )

                valid = valid.filter(
                    F.col("event_timestamp") >= F.lit(cutoff)
                )

            if valid.isEmpty():
                persist_invalid()
                return

        prior_ids = history.select(
            "transaction_id"
        ).dropDuplicates()

        valid = valid.join(
            prior_ids,
            "transaction_id",
            "left_anti"
        )

        if valid.isEmpty():
            persist_invalid()
            return

    latest = max(
        x for x in (latest_in_batch, latest_persisted)
        if x is not None
    )

    stage("historique_delta")

    # 6. Jointure avec les profils préchargés
    valid = valid.join(
        F.broadcast(profiles_df.get()),
        "user_id",
        "left"
    )

    # 7. Jointure avec les indicateurs de menace
    threat_sources = [threat_seed_df.get()]

    # Les indicateurs reçus par Kafka sont relus depuis Delta
    # afin de prendre en compte les nouvelles menaces.
    if Path(paths["threat_indicators"]).exists():
        threat_sources.append(
            spark.read.format("delta")
            .load(paths["threat_indicators"])
            .select("ip_address")
        )

    threat_ips = threat_sources[0]

    for source in threat_sources[1:]:
        threat_ips = threat_ips.unionByName(source)

    threat_ips = (
        threat_ips
        .dropDuplicates(["ip_address"])
        .withColumn("ip_suspecte", F.lit(True))
    )

    valid = (
        valid.join(
            F.broadcast(threat_ips),
            "ip_address",
            "left"
        )
        .fillna({"ip_suspecte": False})
    )

    valid = (
        valid
        .withColumn(
            "montant_moyen",
            F.coalesce("montant_moyen", F.lit(500.0))
        )
        .withColumn("nombre_transactions_5min", F.lit(1))
        .withColumn("changement_zone", F.lit(False))
    )

    valid = valid.withColumn(
        "terminal_code",
        F.when(F.col("terminal_type") == "POS", 1.0)
        .when(F.col("terminal_type") == "MOBILE", 2.0)
        .otherwise(0.0)
    )

    # 8. Combinaison des transactions actuelles et historiques
    current = valid.withColumn("_is_current", F.lit(True))

    if history is not None:
        history = (
            history
            .filter(
                F.col("event_timestamp")
                >= F.lit(latest - timedelta(minutes=15))
            )
            .select(
                "transaction_id",
                "user_id",
                "montant",
                "lieu",
                "event_timestamp",
                "profile_zone",
                "montant_moyen",
                "nombre_transactions_5min",
                "changement_zone",
                "ip_suspecte",
                "terminal_type"
            )
            .withColumn("ip_address", F.lit(None).cast("string"))
            .withColumn("devise", F.lit("MAD"))
            .withColumn("raw_value", F.lit(None).cast("string"))
            .withColumn(
                "terminal_code",
                F.when(F.col("terminal_type") == "POS", 1.0)
                .when(F.col("terminal_type") == "MOBILE", 2.0)
                .otherwise(0.0)
            )
            .withColumn("_is_current", F.lit(False))
        )

        combined = history.unionByName(
            current,
            allowMissingColumns=True
        )
    else:
        combined = current

    combined = combined.withColumn(
        "_epoch",
        F.col("event_timestamp").cast("long")
    )

    user_window = (
        Window.partitionBy("user_id")
        .orderBy(F.col("_epoch").cast("long"))
        .rangeBetween(
            -settings.VELOCITY_WINDOW_SECONDS,
            0
        )
    )

    ordered = (
        Window.partitionBy("user_id")
        .orderBy(
            F.col("event_timestamp").asc(),
            F.col("transaction_id").asc()
        )
    )

    combined = (
        combined
        .withColumn(
            "nombre_transactions_5min",
            F.count(F.lit(1)).over(user_window)
        )
        .withColumn(
            "_previous_place",
            F.lag("lieu").over(ordered)
        )
        .withColumn(
            "_previous_time",
            F.lag("event_timestamp").over(ordered)
        )
        .withColumn(
            "changement_zone",
            F.col("lieu") != F.col("_previous_place")
        )
    )

    # 9. Détection de vélocité
    window_duration = (
        f"{settings.VELOCITY_WINDOW_SECONDS // 60} minutes"
    )
    slide_duration = f"{settings.VELOCITY_SLIDE_SECONDS} seconds"

    velocity_windows = (
        combined
        .groupBy(
            "user_id",
            F.window(
                "event_timestamp",
                window_duration,
                slide_duration
            ).alias("_window")
        )
        .count()
        .filter(F.col("count") > settings.VELOCITY_THRESHOLD)
        .select(
            "user_id",
            F.col("_window.start").alias("_window_start"),
            F.col("_window.end").alias("_window_end")
        )
    )

    velocity_ids = (
        combined.alias("event")
        .join(
            velocity_windows.alias("window"),
            (
                (F.col("event.user_id") == F.col("window.user_id"))
                & (
                    F.col("event.event_timestamp")
                    >= F.col("window._window_start")
                )
                & (
                    F.col("event.event_timestamp")
                    < F.col("window._window_end")
                )
            ),
            "inner"
        )
        .select(
            F.col("event.transaction_id").alias("transaction_id")
        )
        .dropDuplicates()
    )

    current = combined.filter(F.col("_is_current"))

    current = (
        current
        .join(
            velocity_ids.withColumn(
                "velocity_flag",
                F.lit(True)
            ),
            "transaction_id",
            "left"
        )
        .fillna({"velocity_flag": False})
        .withColumn(
            "nombre_transactions_5min",
            F.col("nombre_transactions_5min").cast("int")
        )
    )

    # 10. Préparation des caractéristiques du modèle
    amount_deviation = (
        F.abs(F.col("montant") - F.col("montant_moyen"))
        / F.greatest(F.col("montant_moyen"), F.lit(1.0))
    )

    features_df = (
        current
        .withColumn(
            "heure_transaction",
            F.hour("event_timestamp").cast("double")
        )
        .withColumn(
            "ecart_montant_habituel",
            amount_deviation
        )
        .withColumn(
            "ml_change",
            F.col("changement_zone")
        )
        .persist()
    )

    feature_rows = (
        features_df
        .select(
            "transaction_id",
            "montant",
            "heure_transaction",
            "nombre_transactions_5min",
            "ecart_montant_habituel",
            "ml_change",
            "ip_suspecte",
            "terminal_code"
        )
        .collect()
    )

    scores = isolation_forest_batch_scores(
        model_payload["model"],
        [
            (
                row["transaction_id"],
                row["montant"],
                row["heure_transaction"],
                row["nombre_transactions_5min"],
                row["ecart_montant_habituel"],
                row["ml_change"],
                row["ip_suspecte"],
                row["terminal_code"]
            )
            for row in feature_rows
        ]
    )

    stage("fenetres+features+scoring")

    score_map_items = []

    for transaction_id, score in scores.items():
        score_map_items.extend([
            F.lit(transaction_id),
            F.lit(score)
        ])

    current = features_df.withColumn(
        "ml_score",
        F.create_map(*score_map_items)[F.col("transaction_id")]
    )

    current = current.withColumn(
        "ml_anomaly",
        F.col("ml_score") >= F.lit(model_threshold)
    )

    # 11. Application des règles métier
    current = current.withColumn(
        "triggered_rules",
        F.filter(
            F.array(
                F.when(
                    F.col("montant") > settings.AMOUNT_THRESHOLD_MAD,
                    F.lit("HIGH_AMOUNT")
                ),
                F.when(
                    F.col("velocity_flag"),
                    F.lit("VELOCITY")
                ),
                F.when(
                    F.col("changement_zone")
                    & (
                        (
                            F.col("event_timestamp").cast("long")
                            - F.col("_previous_time").cast("long")
                        ) < settings.GEO_WINDOW_SECONDS
                    ),
                    F.lit("GEO_INCONSISTENCY")
                ),
                F.when(
                    F.col("ip_suspecte"),
                    F.lit("SUSPICIOUS_IP")
                )
            ),
            lambda rule: rule.isNotNull()
        )
    )

    rule_floor = (
        F.when(
            F.array_contains("triggered_rules", "HIGH_AMOUNT"),
            settings.AMOUNT_RULE_SCORE
        )
        .when(
            F.array_contains("triggered_rules", "VELOCITY"),
            settings.VELOCITY_RULE_SCORE
        )
        .when(
            F.array_contains("triggered_rules", "GEO_INCONSISTENCY"),
            settings.GEO_RULE_SCORE
        )
        .when(
            F.array_contains("triggered_rules", "SUSPICIOUS_IP"),
            settings.THREAT_RULE_SCORE
        )
        # Anomalie signalée par le modèle seul : au moins HIGH, comme évalué à l'entraînement
        .when(F.col("ml_anomaly"), settings.HIGH_RISK_THRESHOLD)
        .otherwise(0.05)
    )

    current = current.withColumn(
        "risk_score",
        F.greatest(F.col("ml_score"), rule_floor)
    )

    current = (
        current
        .withColumn(
            "risk_level",
            F.when(
                F.col("risk_score") >= settings.CRITICAL_RISK_THRESHOLD,
                "CRITICAL"
            )
            .when(
                F.col("risk_score") >= settings.HIGH_RISK_THRESHOLD,
                "HIGH"
            )
            .when(F.col("risk_score") >= 0.50, "MEDIUM")
            .otherwise("LOW")
        )
        .withColumn(
            "decision",
            F.when(
                F.col("risk_level").isin("HIGH", "CRITICAL"),
                "BLOCK_SIMULATION"
            ).otherwise("ALLOW")
        )
        .withColumn(
            "dt",
            F.date_format("event_timestamp", "yyyy-MM-dd")
        )
    )

    selected = (
        current
        .select(
            "transaction_id",
            "user_id",
            "montant",
            "devise",
            "lieu",
            "terminal_type",
            "ip_address",
            "event_timestamp",
            "profile_zone",
            "montant_moyen",
            "nombre_transactions_5min",
            "changement_zone",
            "ip_suspecte",
            "ml_score",
            "ml_anomaly",
            "risk_score",
            "risk_level",
            "triggered_rules",
            "decision",
            "dt"
        )
        .persist()
    )

    transaction_count = selected.count()

    # 12. Construction des alertes
    alerts = (
        selected
        .filter(F.col("decision") == "BLOCK_SIMULATION")
        .select(
            F.concat(
                F.lit("ALT-"),
                F.col("transaction_id")
            ).alias("alert_id"),
            "transaction_id",
            "user_id",
            "risk_level",
            "risk_score",
            "ml_score",
            "triggered_rules",
            "ml_anomaly",
            "decision",
            "event_timestamp",
            now.alias("alert_timestamp"),
            "dt"
        )
        .persist()
    )

    alert_count = alerts.count()

    # 13. Publication des alertes dans Kafka
    if alert_count:
        (
            alerts.selectExpr(
                "CAST(transaction_id AS STRING) AS key",
                f"to_json(struct({', '.join(ALERT_FIELDS)})) AS value"
            )
            .write.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("topic", settings.ALERT_TOPIC)
            .save()
        )

    stage("alerte_kafka")

    # 14. Persistance dans Delta Lake
    persist_invalid()

    write_delta(
        selected,
        "clean_transactions",
        paths["clean_transactions"],
        ["risk_level", "dt"],
        batch_id,
        delta_app_id
    )

    if alert_count:
        write_delta(
            alerts,
            "fraud_alerts",
            paths["fraud_alerts"],
            ["risk_level", "dt"],
            batch_id,
            delta_app_id
        )

    alerts.unpersist()
    selected.unpersist()
    features_df.unpersist()

    stage("delta")

    LOG.info(
        "microbatch=%d transactions=%d alerts=%d",
        batch_id,
        transaction_count,
        alert_count
    )


def process_batch(batch, batch_id, *args):
    """Encadre le traitement avec la persistance du micro-batch."""

    started = time.perf_counter()
    batch = batch.persist()

    deferred: list = []

    try:
        _process_batch(batch, batch_id, *args, deferred)

        # Audit différé : après la publication des alertes
        for write in deferred:
            write()
    finally:
        batch.unpersist()

        LOG.info(
            "microbatch=%d duree=%.1fs",
            batch_id,
            time.perf_counter() - started
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--bootstrap",
        default=settings.BOOTSTRAP_SERVERS
    )
    parser.add_argument(
        "--delta-dir",
        type=Path,
        default=settings.DELTA_DIR
    )
    parser.add_argument(
        "--checkpoint-dir",
        type=Path,
        default=settings.CHECKPOINT_DIR
    )
    parser.add_argument(
        "--model",
        type=Path,
        default=settings.MODEL_PATH
    )
    parser.add_argument(
        "--starting-offsets",
        choices=["earliest", "latest"],
        default="latest"
    )

    args = parser.parse_args()

    try:
        from scripts.spark_runtime import pin_pyspark_runtime
        spark_version = pin_pyspark_runtime()

        import joblib

        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

    except ImportError as exc:
        raise SystemExit(
            "Installez les dépendances Python avec "
            "`python -m pip install -r requirements.txt`."
        ) from exc

    if not args.model.exists():
        raise SystemExit(
            f"Modèle absent : {args.model}. "
            "Lancez d'abord `python -m scripts.fraud_ml_pipeline`."
        )

    model_payload = joblib.load(args.model)

    LOG.info(
        "Runtime PySpark épinglé : %s",
        spark_version
    )

    packages = (
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"
    )

    builder = (
        SparkSession.builder
        .appName("bank-fraud-detection")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.jars.packages", packages)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )

    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=[packages]
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    profiles_df = None
    threat_seed_df = None

    try:
        # Initialisation des tables Delta
        initialize(spark, args.delta_dir)

        # Chargement unique des profils utilisateurs
        profiles_path = (
            settings.DATA_DIR
            / "user_profiles"
            / "profiles.json"
        )

        profiles_df = ReloadableFrame(
            spark,
            profiles_path,
            "user_id STRING, zone_habituelle STRING, montant_moyen DOUBLE",
            (
                "user_id",
                F.col("zone_habituelle").alias("profile_zone"),
                F.col("montant_moyen").cast("double")
            )
        )

        # Chargement unique des indicateurs initiaux
        seed_path = (
            settings.DATA_DIR
            / "threat_intel"
            / "indicators.json"
        )

        threat_seed_df = ReloadableFrame(
            spark,
            seed_path,
            "ip_address STRING",
            ("ip_address",)
        )

        # Matérialisation des caches au démarrage (rechargés si le fichier change)
        profiles_df.get()
        threat_seed_df.get()

        LOG.info("Profils utilisateurs chargés en cache.")
        LOG.info("Indicateurs initiaux chargés en cache.")

        args.checkpoint_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        stream = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                args.bootstrap
            )
            .option(
                "subscribe",
                ",".join(settings.INPUT_TOPICS)
            )
            .option(
                "startingOffsets",
                args.starting_offsets
            )
            .option("failOnDataLoss", "false")
            .load()
        )

        query = (
            stream.writeStream
            .foreachBatch(
                lambda batch, batch_id: process_batch(
                    batch,
                    batch_id,
                    spark,
                    model_payload,
                    args.bootstrap,
                    args.delta_dir,
                    f"fraud_stream:{args.checkpoint_dir.resolve()}",
                    profiles_df,
                    threat_seed_df
                )
            )
            .option(
                "checkpointLocation",
                str(args.checkpoint_dir.resolve())
            )
            .trigger(processingTime="1 second")
            .start()
        )

        LOG.info(
            "Streaming démarré sur %s",
            ",".join(settings.INPUT_TOPICS)
        )

        query.awaitTermination()

    except KeyboardInterrupt:
        LOG.info(
            "Arrêt demandé; le checkpoint est conservé pour reprise."
        )

    finally:
        if profiles_df is not None:
            profiles_df.unpersist()

        if threat_seed_df is not None:
            threat_seed_df.unpersist()

        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    main()