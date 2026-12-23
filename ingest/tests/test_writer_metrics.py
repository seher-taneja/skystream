"""Needs prometheus-client (installed in CI and in your dev environment)."""

from prometheus_client import CollectorRegistry

from skystream_ingest.metrics import PrometheusWriterMetrics


def test_writer_numbers_appear_in_the_prometheus_text() -> None:
    metrics = PrometheusWriterMetrics(CollectorRegistry())
    metrics.batch_done(size=40, seconds=0.02, inserted=38, duplicates=2)
    metrics.dead_lettered("not_json", 3)
    metrics.consumer_lag(0, 12)
    metrics.consumer_lag(1, 0)
    metrics.store_error()
    metrics.poll_succeeded(1765735385.0)
    text = metrics.render().decode()
    assert "skystream_db_writer_rows_inserted_total 38.0" in text
    assert "skystream_db_writer_duplicates_skipped_total 2.0" in text
    assert 'skystream_db_writer_dead_lettered_total{reason="not_json"} 3.0' in text
    assert 'skystream_db_writer_consumer_lag_records{partition="0"} 12.0' in text
    assert "skystream_db_writer_retryable_errors_total 1.0" in text
    assert "skystream_db_writer_batch_size_records_count 1.0" in text
    assert "skystream_db_writer_batch_size_records_sum 40.0" in text
    assert "skystream_db_writer_insert_seconds_count 1.0" in text
