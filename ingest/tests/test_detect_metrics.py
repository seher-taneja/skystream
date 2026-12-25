"""Needs prometheus-client (installed in CI and in your dev environment)."""

from prometheus_client import CollectorRegistry

from skystream_ingest.detect_metrics import PrometheusAlertWriterMetrics, PrometheusDetectorMetrics


def test_detector_numbers_appear_in_the_prometheus_text() -> None:
    metrics = PrometheusDetectorMetrics(CollectorRegistry())
    metrics.reports(10, 2)
    metrics.invalid("not_json", 3)
    metrics.alerts("go_around", "open", 1)
    metrics.batch_seconds(0.01)
    metrics.state(7500, 31000, 52_000_000)
    metrics.forgotten(4)
    metrics.consumer_lag(1, 9)
    metrics.sink_error()
    metrics.poll_succeeded(1765735385.0)
    text = metrics.render().decode()
    assert "skystream_detectors_reports_processed_total 10.0" in text
    assert "skystream_detectors_reports_ignored_total 2.0" in text
    assert 'skystream_detectors_messages_invalid_total{reason="not_json"} 3.0' in text
    assert 'skystream_detectors_alerts_published_total{kind="go_around",status="open"} 1.0' in text
    assert "skystream_detectors_aircraft_tracked 7500.0" in text
    assert "skystream_detectors_history_reports 31000.0" in text
    assert "skystream_detectors_process_resident_memory_bytes 5.2e+07" in text
    assert "skystream_detectors_aircraft_forgotten_total 4.0" in text
    assert 'skystream_detectors_consumer_lag_records{partition="1"} 9.0' in text
    assert "skystream_detectors_retryable_errors_total 1.0" in text


def test_alert_writer_numbers_appear_in_the_prometheus_text() -> None:
    metrics = PrometheusAlertWriterMetrics(CollectorRegistry())
    metrics.batch_done(0.02, 5, 2)
    metrics.dead_lettered("not_json", 1)
    metrics.consumer_lag(0, 3)
    metrics.store_error()
    metrics.poll_succeeded(1765735385.0)
    text = metrics.render().decode()
    assert "skystream_alert_writer_alerts_applied_total 5.0" in text
    assert "skystream_alert_writer_alerts_ignored_stale_total 2.0" in text
    assert 'skystream_alert_writer_dead_lettered_total{reason="not_json"} 1.0' in text
    assert "skystream_alert_writer_batch_seconds_count 1.0" in text
    assert "skystream_alert_writer_retryable_errors_total 1.0" in text
