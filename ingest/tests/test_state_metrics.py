"""Needs prometheus-client (installed in CI and in your dev environment)."""

from prometheus_client import CollectorRegistry

from skystream_ingest.metrics import PrometheusStateMetrics


def test_state_cache_numbers_appear_in_the_prometheus_text() -> None:
    metrics = PrometheusStateMetrics(CollectorRegistry())
    metrics.applied(10)
    metrics.ignored_older(2)
    metrics.ignored_too_old(1)
    metrics.invalid("not_json", 4)
    metrics.batch_seconds(0.01)
    metrics.tracked(7500)
    metrics.removed(3)
    metrics.consumer_lag(2, 9)
    metrics.store_error()
    metrics.poll_succeeded(1765735385.0)
    text = metrics.render().decode()
    assert "skystream_state_cache_reports_applied_total 10.0" in text
    assert "skystream_state_cache_reports_ignored_older_total 2.0" in text
    assert "skystream_state_cache_reports_ignored_too_old_total 1.0" in text
    assert 'skystream_state_cache_messages_invalid_total{reason="not_json"} 4.0' in text
    assert "skystream_state_cache_aircraft_tracked 7500.0" in text
    assert "skystream_state_cache_aircraft_removed_total 3.0" in text
    assert 'skystream_state_cache_consumer_lag_records{partition="2"} 9.0' in text
    assert "skystream_state_cache_retryable_errors_total 1.0" in text
    assert "skystream_state_cache_batch_seconds_count 1.0" in text
