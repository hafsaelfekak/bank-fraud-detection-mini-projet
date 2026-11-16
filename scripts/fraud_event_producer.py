"""Génère des événements synthétiques et les publie dans Kafka."""

from __future__ import annotations

import argparse
import json
import logging
import math
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Iterator

from config import settings

LOG = logging.getLogger("fraud-producer")
SAMPLE_IPS = ["196.200.45.12", "196.200.45.13", "102.67.14.9", "41.140.22.5"]
USERS = ["USR-001", "USR-002", "USR-003", "USR-004", "USR-005"]
PLACES = ["Casablanca", "Rabat", "Marrakech", "Fès", "Tanger"]
# Canaux du sujet : paiement TPE (POS), e-commerce (WEB), application mobile (MOBILE).
TERMINALS = ["WEB", "POS", "MOBILE"]
# Mode "mixed" : le trafic normal est réparti sur un grand nombre d'utilisateurs, parcourus
# à tour de rôle, afin qu'il ne déclenche pas la règle de vélocité (> 3 transactions / 5 min).
NORMAL_USER_POOL = [f"USR-{n:03d}" for n in range(100, 600)]
FRAUD_SCENARIOS = ["amount", "velocity", "geographic", "suspicious_ip"]
ALL_SCENARIOS = ["normal", "amount", "velocity", "geographic", "suspicious_ip", "mixed", "invalid", "late"]


def make_transaction(
    user_id: str,
    timestamp: datetime,
    *,
    amount: float = 200.0,
    place: str = "Casablanca",
    ip: str = SAMPLE_IPS[0],
    terminal: str = "WEB",
) -> dict[str, Any]:
    return {
        "transaction_id": f"TXN-{uuid.uuid4().hex[:12].upper()}",
        "user_id": user_id,
        "montant": round(amount, 2),
        "devise": "MAD",
        "lieu": place,
        "terminal_type": terminal,
        "ip_address": ip,
        "timestamp": timestamp.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
    }


def scenario_transactions(scenario: str, count: int = 1, now: datetime | None = None) -> list[dict[str, Any]]:
    """Crée un scénario reproductible avec des horodatages cohérents."""
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if scenario == "velocity":
        total = max(4, count)
        start = now - timedelta(seconds=30 * (total - 1))
        return [make_transaction("USR-001", start + timedelta(seconds=30 * i), amount=210 + i) for i in range(total)]
    if scenario == "geographic":
        return [
            make_transaction("USR-002", now - timedelta(minutes=5), amount=240, place="Rabat"),
            make_transaction("USR-002", now, amount=260, place="Casablanca"),
        ]
    if scenario == "amount":
        return [make_transaction("USR-003", now - timedelta(seconds=count - i - 1), amount=10_001) for i in range(count)]
    if scenario == "suspicious_ip":
        return [make_transaction("USR-004", now - timedelta(seconds=count - i - 1), amount=350, ip="203.0.113.66") for i in range(count)]
    if scenario == "normal":
        return [make_transaction(USERS[i % len(USERS)], now - timedelta(seconds=count - i - 1), amount=120 + i * 15,
                                 place=PLACES[i % len(PLACES)], terminal=TERMINALS[i % len(TERMINALS)]) for i in range(count)]
    if scenario == "late":
        # T07 : événement daté de plus de 10 minutes (hors watermark de 2 minutes).
        return [make_transaction("USR-005", now - timedelta(minutes=10, seconds=count - i - 1), amount=180, place="Tanger") for i in range(count)]
    if scenario == "invalid":
        # T06 : transactions « porteuses » ; events_for_transaction publie un JSON tronqué à leur place.
        return [make_transaction("USR-001", now) for _ in range(count)]
    raise ValueError(f"Scénario inconnu : {scenario}")


def mixed_stream(
    fraud_ratio: float,
    seed: int | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> Iterator[tuple[dict[str, Any], str]]:
    """Flux continu (infini) de couples (transaction, scénario).

    `fraud_ratio` est la proportion de tirages qui déclenchent un scénario frauduleux
    (montant, vélocité, géographique, IP suspecte) ; les autres tirages sont des
    transactions normales. Un scénario de vélocité ou géographique produit plusieurs
    transactions d'un coup. `seed` rend la séquence de scénarios reproductible.
    """
    rng = random.Random(seed)
    cursor = 0
    while True:
        now = now_fn() if now_fn else datetime.now(timezone.utc)
        if rng.random() < fraud_ratio:
            scenario = rng.choice(FRAUD_SCENARIOS)
            for transaction in scenario_transactions(scenario, 1, now):
                yield transaction, scenario
        else:
            user = NORMAL_USER_POOL[cursor % len(NORMAL_USER_POOL)]
            cursor += 1
            amount = min(max(rng.lognormvariate(math.log(350), 0.6), 20.0), 3000.0)
            yield make_transaction(
                user, now, amount=amount, place=PLACES[int(user[-3:]) % len(PLACES)],
                ip=rng.choice(SAMPLE_IPS), terminal=rng.choice(TERMINALS),
            ), "normal"


def events_for_transaction(transaction: dict[str, Any], scenario: str) -> Iterable[tuple[str, Any]]:
    """Ajoute un contexte réseau/sécurité synthétique; crée le flux TI du cas IP suspecte."""
    stamp = transaction["timestamp"]
    if scenario == "invalid":
        yield settings.TRANSACTION_TOPIC, b'{"transaction_id": "TXN-INVALID", "montant": '  # JSON tronqué
        return
    yield settings.TRANSACTION_TOPIC, transaction
    yield settings.NETWORK_TOPIC, {
        "event_id": f"NET-{transaction['transaction_id']}", "ip_address": transaction["ip_address"],
        "destination_ip": "192.0.2.10", "protocol": "HTTPS", "bytes": 1024, "timestamp": stamp,
    }
    yield settings.SECURITY_TOPIC, {
        "event_id": f"SEC-{transaction['transaction_id']}", "user_id": transaction["user_id"],
        "ip_address": transaction["ip_address"], "event_type": "transaction_attempt",
        "severity": "high" if scenario == "suspicious_ip" else "info", "timestamp": stamp,
    }
    if scenario == "suspicious_ip":
        yield settings.THREAT_TOPIC, {
            "ip_address": transaction["ip_address"], "threat_type": "synthetic_test_indicator",
            "severity": "high", "source": "fraud_event_producer", "observed_at": stamp,
        }


def _event_key(event: Any, transaction: dict[str, Any]) -> str:
    if isinstance(event, bytes):
        return str(transaction["transaction_id"])
    return str(event.get("transaction_id", event.get("ip_address", event.get("event_id", ""))))


def _serialize(value: Any) -> bytes:
    if isinstance(value, bytes):  # message volontairement mal formé (scénario "invalid")
        return value
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def publish(scenario: str, count: int, interval: float, bootstrap: str,
            fraud_ratio: float = 0.1, seed: int | None = None) -> int:
    """Publie un scénario. En mode "mixed", `count` = nombre de transactions (0 = jusqu'à Ctrl+C)."""
    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise RuntimeError("Installez les dépendances avec `python -m pip install -r requirements.txt`.") from exc

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=_serialize,
        key_serializer=lambda value: value.encode("utf-8"),
        retries=5,
        acks="all",
    )
    if scenario == "mixed":
        pairs: Iterator[tuple[dict[str, Any], str]] = mixed_stream(fraud_ratio, seed)
        limit = count or None
    else:
        pairs = iter([(tx, scenario) for tx in scenario_transactions(scenario, count)])
        limit = None
    sent = tx_count = 0
    try:
        for transaction, tx_scenario in pairs:
            for topic, event in events_for_transaction(transaction, tx_scenario):
                key = _event_key(event, transaction)
                metadata = producer.send(topic, key=key, value=event).get(timeout=30)
                LOG.info("scenario=%s topic=%s partition=%s offset=%s key=%s", tx_scenario, metadata.topic, metadata.partition, metadata.offset, key)
                sent += 1
            tx_count += 1
            if limit is not None and tx_count >= limit:
                break
            if interval > 0:
                time.sleep(interval)
        producer.flush(timeout=30)
    except KeyboardInterrupt:
        LOG.info("Arrêt demandé (Ctrl+C).")
    finally:
        producer.close(timeout=30)
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=ALL_SCENARIOS, default="normal",
                        help="mixed = flux continu mélangeant normal et fraudes ; invalid = JSON mal formé (T06) ; late = événement tardif (T07).")
    parser.add_argument("--count", type=int, default=10,
                        help="Nombre de transactions (velocity en produit au moins 4). Avec --scenario mixed, 0 = flux continu jusqu'à Ctrl+C.")
    parser.add_argument("--fraud-ratio", type=float, default=0.1, help="Proportion de scénarios frauduleux en mode mixed (0 à 1).")
    parser.add_argument("--seed", type=int, default=None, help="Graine du mode mixed (séquence de scénarios reproductible).")
    parser.add_argument("--interval", type=float, default=0.2, help="Pause entre transactions, en secondes.")
    parser.add_argument("--bootstrap", default=settings.BOOTSTRAP_SERVERS)
    args = parser.parse_args()
    if args.count < 0 or (args.count == 0 and args.scenario != "mixed") or args.interval < 0:
        parser.error("--count doit être positif (0 autorisé seulement avec --scenario mixed) et --interval non négatif")
    if not 0.0 <= args.fraud_ratio <= 1.0:
        parser.error("--fraud-ratio doit être compris entre 0 et 1")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sent = publish(args.scenario, args.count, args.interval, args.bootstrap, args.fraud_ratio, args.seed)
    LOG.info("Publication terminée : %d événements", sent)


if __name__ == "__main__":
    main()
