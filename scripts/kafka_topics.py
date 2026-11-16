"""Crée ou vérifie les cinq topics du projet."""

from __future__ import annotations

import argparse
import time

from config import settings


def create_topics(bootstrap: str, wait_seconds: int = 90) -> None:
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import KafkaError, TopicAlreadyExistsError

    deadline = time.monotonic() + wait_seconds
    admin = None
    last_error = None
    while admin is None:
        candidate = None
        try:
            candidate = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="fraud-topic-setup",
                request_timeout_ms=5000, api_version_auto_timeout_ms=5000)
            candidate.list_topics()
            admin = candidate
        except KafkaError as exc:
            last_error = exc
            if candidate is not None:
                candidate.close()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(
                    f"Kafka n'est pas joignable sur {bootstrap} après {wait_seconds}s. "
                    "Vérifiez `docker compose ps` et `docker compose logs kafka`."
                ) from last_error
            print(f"Kafka n'est pas encore prêt sur {bootstrap}; nouvelle tentative dans 2 s...", flush=True)
            time.sleep(min(2.0, remaining))

    names = [*settings.INPUT_TOPICS, settings.ALERT_TOPIC]
    try:
        existing = set(admin.list_topics())
        for name in names:
            if name in existing:
                print(f"Existe déjà : {name}")
                continue
            try:
                # Création unitaire: kafka-python lève TopicAlreadyExistsError
                # au niveau de l'appel lorsque la réponse contient une erreur.
                admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)], validate_only=False)
                existing.add(name)
                print(f"Créé : {name}")
            except TopicAlreadyExistsError:
                existing = set(admin.list_topics())
                if name not in existing:
                    raise
                print(f"Existe déjà : {name}")
    finally:
        admin.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=settings.BOOTSTRAP_SERVERS)
    parser.add_argument("--wait-seconds", type=int, default=90, help="Durée maximale d'attente du broker Kafka.")
    args = parser.parse_args()
    create_topics(args.bootstrap, args.wait_seconds)


if __name__ == "__main__":
    main()
