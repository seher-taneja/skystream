"""Needs prometheus-client (installed in CI and in your dev environment)."""

from prometheus_client import CollectorRegistry

from skystream_ingest.metrics import PrometheusMetrics


def render(metrics: PrometheusMetrics) -> str:
    return metrics.render().decode()


def test_counters_gauges_and_labels_appear_in_the_prometheus_text() -> None:
    metrics = PrometheusMetrics(CollectorRegistry())
    metrics.published("opensky", 5)
    metrics.dropped("position_jump", 2)
    metrics.poll("world", "ok")
    metrics.poll("focus", "rate_limited")
    metrics.credits_remaining(3744)
    metrics.buffer_size(7)
    metrics.kafka_send_errors(3)
    metrics.poll_succeeded(1765735385.0)
    metrics.corrected("callsign_discarded", 4)
    metrics.batch_error()
    metrics.recorder_error()
    text = render(metrics)
    assert 'skystream_collector_reports_published_total{source="opensky"} 5.0' in text
    assert 'skystream_collector_reports_dropped_total{reason="position_jump"} 2.0' in text
    assert 'skystream_collector_polls_total{outcome="ok",tier="world"} 1.0' in text
    assert 'skystream_collector_polls_total{outcome="rate_limited",tier="focus"} 1.0' in text
    assert "skystream_collector_opensky_credits_remaining 3744.0" in text
    assert "skystream_collector_kafka_buffer_records 7.0" in text
    assert "skystream_collector_kafka_send_errors_total 3.0" in text
    assert 'skystream_collector_reports_corrected_total{reason="callsign_discarded"} 4.0' in text
    assert "skystream_collector_batch_errors_total 1.0" in text
    assert "skystream_collector_recorder_errors_total 1.0" in text
    assert "skystream_collector_last_successful_poll_timestamp_seconds 1.765735385e+09" in text


def test_each_instance_has_its_own_registry() -> None:
    a, b = PrometheusMetrics(CollectorRegistry()), PrometheusMetrics(CollectorRegistry())
    a.published("opensky", 1)
    assert "skystream_collector_reports_published_total{" not in render(b)
