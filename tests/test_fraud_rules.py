from datetime import datetime, timedelta, timezone

from scripts.fraud_rules import decide_risk, detect_rules, validate_transaction


def transaction(timestamp, **overrides):
    item = {"transaction_id": "TXN-1", "user_id": "USR-1", "montant": 200, "devise": "MAD",
            "lieu": "Rabat", "terminal_type": "WEB", "ip_address": "192.0.2.1",
            "timestamp": timestamp.isoformat().replace("+00:00", "Z")}
    item.update(overrides)
    return item


def test_t01_normal_transaction_is_valid_and_has_no_rule():
    event = transaction(datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert validate_transaction(event) == []
    assert detect_rules(event) == []


def test_t02_amount_rule_is_strictly_above_10000():
    at_limit = transaction(datetime(2026, 1, 1, tzinfo=timezone.utc), montant=10_000)
    over_limit = transaction(datetime(2026, 1, 1, tzinfo=timezone.utc), montant=10_001)
    assert "HIGH_AMOUNT" not in detect_rules(at_limit)
    assert "HIGH_AMOUNT" in detect_rules(over_limit)


def test_t03_velocity_requires_more_than_three_in_five_minutes():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    previous = [transaction(start + timedelta(seconds=30 * i)) for i in range(3)]
    assert "VELOCITY" in detect_rules(transaction(start + timedelta(seconds=90)), previous)
    outside_window = [transaction(start - timedelta(minutes=6)) for _ in range(3)]
    assert "VELOCITY" not in detect_rules(transaction(start), outside_window)


def test_t04_geographic_change_within_fifteen_minutes():
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    prior = transaction(start, lieu="Rabat")
    assert "GEO_INCONSISTENCY" in detect_rules(transaction(start + timedelta(minutes=14), lieu="Casablanca"), [prior])
    assert "GEO_INCONSISTENCY" not in detect_rules(transaction(start + timedelta(minutes=15), lieu="Casablanca"), [prior])


def test_t05_suspicious_ip_is_included_as_contextual_rule():
    event = transaction(datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert "SUSPICIOUS_IP" in detect_rules(event, suspicious_ip=True)


def test_priority_alert_and_block_are_simulated():
    score, level, decision = decide_risk(["HIGH_AMOUNT"], 0.1)
    assert score == 0.99
    assert level == "CRITICAL"
    assert decision == "BLOCK_SIMULATION"


def test_invalid_json_payload_fields_are_rejected():
    assert "missing_user_id" in validate_transaction({"transaction_id": "TXN-1"})
