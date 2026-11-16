"""Mesure la latence événement -> alerte depuis security-alerts (médiane, P95, min, max).

Latence = alert_timestamp - event_timestamp, deux champs présents dans chaque alerte.
Exemple : lancer le streaming, puis
    python -m scripts.measure_latency --max-messages 20 --timeout-ms 120000
dans un terminal, et injecter 20 transactions `amount` dans un autre.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
from pathlib import Path

from config import settings
from scripts.fraud_rules import parse_timestamp


def alert_latency_seconds(alert: dict) -> float:
    """Délai en secondes entre l'événement et l'émission de l'alerte."""
    return (parse_timestamp(alert["alert_timestamp"]) - parse_timestamp(alert["event_timestamp"])).total_seconds()


def latency_stats(values: list[float]) -> dict[str, float]:
    """Min / médiane / P95 (rang le plus proche) / max d'une liste de latences."""
    if not values:
        return {"count": 0}
    ordered = sorted(values)
    p95_index = max(0, math.ceil(0.95 * len(ordered)) - 1)
    return {
        "count": len(ordered),
        "min_s": round(ordered[0], 3),
        "median_s": round(statistics.median(ordered), 3),
        "p95_s": round(ordered[p95_index], 3),
        "max_s": round(ordered[-1], 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default=settings.BOOTSTRAP_SERVERS)
    parser.add_argument("--max-messages", type=int, default=20, help="Nombre d'alertes à observer.")
    parser.add_argument("--timeout-ms", type=int, default=120_000, help="Arrêt si aucune alerte n'arrive dans ce délai.")
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--output", type=Path, default=None, help="Fichier JSON où enregistrer les statistiques.")
    args = parser.parse_args()
    try:
        from kafka import KafkaConsumer
    except ImportError as exc:
        raise SystemExit("Installez kafka-python avec `python -m pip install -r requirements.txt`.") from exc

    consumer = KafkaConsumer(
        settings.ALERT_TOPIC, bootstrap_servers=args.bootstrap, enable_auto_commit=False,
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        consumer_timeout_ms=args.timeout_ms, value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    latencies: list[float] = []
    print(f"Observation de {settings.ALERT_TOPIC} ({args.max_messages} alertes max)...")
    try:
        for message in consumer:
            try:
                latencies.append(alert_latency_seconds(message.value))
            except (KeyError, TypeError, ValueError):
                continue  # alerte incomplète : ignorée
            if len(latencies) >= args.max_messages:
                break
    finally:
        consumer.close()
    stats = latency_stats(latencies)
    print(json.dumps(stats, indent=2))
    if args.output:
        args.output.write_text(json.dumps(stats, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
