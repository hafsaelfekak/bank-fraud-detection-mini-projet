from datetime import datetime, timezone

from scripts.fraud_event_producer import events_for_transaction, scenario_transactions


def test_scenario_producer_payload_and_unique_ids():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    events = scenario_transactions("normal", 5, start)
    assert len({row["transaction_id"] for row in events}) == 5
    assert all(row["devise"] == "MAD" and row["timestamp"].endswith("Z") for row in events)


def test_velocity_generator_produces_four_transactions_inside_five_minutes():
    events = scenario_transactions("velocity", 1, datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert len(events) == 4
    assert events[0]["timestamp"] == "2025-12-31T23:58:30Z"
    assert events[-1]["timestamp"] == "2026-01-01T00:00:00Z"


def test_geographic_scenario_changes_city_inside_fifteen_minutes():
    events = scenario_transactions("geographic", now=datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert events[0]["user_id"] == events[1]["user_id"]
    assert events[0]["lieu"] != events[1]["lieu"]
    assert events[0]["timestamp"] == "2025-12-31T23:55:00Z"
    assert events[1]["timestamp"] == "2026-01-01T00:00:00Z"


def test_suspicious_ip_scenario_publishes_indicator():
    tx = scenario_transactions("suspicious_ip", 1, datetime(2026, 1, 1, tzinfo=timezone.utc))[0]
    topics = [topic for topic, _ in events_for_transaction(tx, "suspicious_ip")]
    assert "threat-intel" in topics


def test_mixed_stream_is_reproducible_with_seed():
    from itertools import islice

    from scripts.fraud_event_producer import mixed_stream

    clock = lambda: datetime(2026, 1, 1, tzinfo=timezone.utc)
    first = [(s, tx["montant"]) for tx, s in islice(mixed_stream(0.3, seed=11, now_fn=clock), 60)]
    second = [(s, tx["montant"]) for tx, s in islice(mixed_stream(0.3, seed=11, now_fn=clock), 60)]
    assert first == second


def test_mixed_stream_fraud_ratio_extremes_and_terminals():
    from itertools import islice

    from scripts.fraud_event_producer import mixed_stream

    clock = lambda: datetime(2026, 1, 1, tzinfo=timezone.utc)
    only_normal = list(islice(mixed_stream(0.0, seed=1, now_fn=clock), 200))
    assert {s for _, s in only_normal} == {"normal"}
    assert {tx["terminal_type"] for tx, _ in only_normal} == {"WEB", "POS", "MOBILE"}
    only_fraud = list(islice(mixed_stream(1.0, seed=1, now_fn=clock), 60))
    assert "normal" not in {s for _, s in only_fraud}
    assert {s for _, s in only_fraud} <= {"amount", "velocity", "geographic", "suspicious_ip"}


def test_mixed_normal_traffic_does_not_trigger_velocity():
    from collections import Counter
    from itertools import islice

    from scripts.fraud_event_producer import mixed_stream

    clock = lambda: datetime(2026, 1, 1, tzinfo=timezone.utc)
    users = Counter(tx["user_id"] for tx, _ in islice(mixed_stream(0.0, seed=2, now_fn=clock), 1000))
    assert max(users.values()) <= 2  # 1000 transactions réparties sur 500 utilisateurs


def test_invalid_scenario_publishes_malformed_json_and_late_is_old():
    import json

    import pytest

    from scripts.fraud_event_producer import events_for_transaction

    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    carrier = scenario_transactions("invalid", 1, now)[0]
    topic, payload = next(iter(events_for_transaction(carrier, "invalid")))
    assert topic == "financial-transactions" and isinstance(payload, bytes)
    with pytest.raises(json.JSONDecodeError):
        json.loads(payload)
    late = scenario_transactions("late", 1, now)[0]
    assert late["timestamp"] == "2025-12-31T23:50:00Z"  # exactement 10 minutes avant
