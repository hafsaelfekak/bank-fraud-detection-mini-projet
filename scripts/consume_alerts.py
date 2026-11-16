"""Affiche les alertes et le blocage simulé depuis security-alerts."""

from __future__ import annotations

import argparse
import json

from config import settings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=settings.BOOTSTRAP_SERVERS)
    parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()
    try:
        from kafka import KafkaConsumer
    except ImportError as exc:
        raise SystemExit("Installez kafka-python avec `python -m pip install -r requirements.txt`.") from exc
    consumer = KafkaConsumer(settings.ALERT_TOPIC, bootstrap_servers=args.bootstrap,
        auto_offset_reset="earliest" if args.from_beginning else "latest", enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")))
    print("En écoute sur security-alerts (Ctrl+C pour arrêter)")
    try:
        for message in consumer:
            alert = message.value
            print(json.dumps(alert, ensure_ascii=False, indent=2))
            if alert.get("decision") == "BLOCK_SIMULATION":
                print(f"[SIMULATION] Blocage demandé pour la transaction {alert.get('transaction_id')}.")
    except KeyboardInterrupt:
        print("Arrêt du consommateur.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
