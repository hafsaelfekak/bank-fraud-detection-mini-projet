from scripts.measure_latency import alert_latency_seconds, latency_stats


def test_alert_latency_is_alert_minus_event_time():
    alert = {"event_timestamp": "2026-11-13T10:00:00.000Z", "alert_timestamp": "2026-11-13T10:00:14.500Z"}
    assert alert_latency_seconds(alert) == 14.5


def test_latency_stats_median_and_p95():
    stats = latency_stats([float(v) for v in range(1, 21)])
    assert stats["count"] == 20 and stats["min_s"] == 1.0 and stats["max_s"] == 20.0
    assert stats["median_s"] == 10.5 and stats["p95_s"] == 19.0


def test_latency_stats_handles_no_alert():
    assert latency_stats([]) == {"count": 0}
