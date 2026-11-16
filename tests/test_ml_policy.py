from scripts.fraud_rules import decide_risk


def test_ml_anomaly_alone_reaches_high_and_blocks():
    score, level, decision = decide_risk([], 0.70, ml_anomaly=True)
    assert level == "HIGH" and decision == "BLOCK_SIMULATION" and score >= 0.75


def test_below_threshold_without_rule_is_allowed():
    _, level, decision = decide_risk([], 0.70, ml_anomaly=False)
    assert level != "HIGH" and decision == "ALLOW"