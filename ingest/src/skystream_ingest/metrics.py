"""Prometheus metrics for the collector (prometheus-client)."""

from typing import Protocol

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest


class CollectorMetrics(Protocol):
    """What the collector reports. Tests use a fake; production uses PrometheusMetrics."""

    def published(self, source: str, count: int) -> None: ...
    def dropped(self, reason: str, count: int) -> None: ...
    def poll(self, tier: str, outcome: str) -> None: ...
    def credits_remaining(self, value: int) -> None: ...
    def buffer_size(self, value: int) -> None: ...
    def kafka_send_errors(self, count: int) -> None: ...
    def poll_succeeded(self, unix_seconds: float) -> None: ...
    def corrected(self, reason: str, count: int) -> None: ...
    def batch_error(self) -> None: ...
    def recorder_error(self) -> None: ...


class PrometheusMetrics:
    def __init__(self, registry: CollectorRegistry) -> None:
        self._registry = registry
        p = "skystream_collector_"
        self._published = Counter(
            p + "reports_published", "Reports delivered to Kafka", ["source"], registry=registry
        )
        self._dropped = Counter(
            p + "reports_dropped", "Reports dropped, by reason", ["reason"], registry=registry
        )
        self._polls = Counter(
            p + "polls", "Source polls, by tier and outcome", ["tier", "outcome"], registry=registry
        )
        self._credits = Gauge(
            p + "opensky_credits_remaining", "OpenSky credits left today", registry=registry
        )
        self._buffer = Gauge(
            p + "kafka_buffer_records", "Records waiting for Kafka", registry=registry
        )
        self._kafka_errors = Counter(
            p + "kafka_send_errors", "Records Kafka did not accept", registry=registry
        )
        self._corrected = Counter(
            p + "reports_corrected",
            "Reports kept after discarding one bad field, by reason",
            ["reason"],
            registry=registry,
        )
        self._batch_errors = Counter(
            p + "batch_errors", "Batches that hit an unexpected error", registry=registry
        )
        self._recorder_errors = Counter(
            p + "recorder_errors", "Batches that could not be written to file", registry=registry
        )
        self._last_poll = Gauge(
            p + "last_successful_poll_timestamp_seconds",
            "Unix time of the last successful poll",
            registry=registry,
        )

    def published(self, source: str, count: int) -> None:
        self._published.labels(source).inc(count)

    def dropped(self, reason: str, count: int) -> None:
        self._dropped.labels(reason).inc(count)

    def poll(self, tier: str, outcome: str) -> None:
        self._polls.labels(tier, outcome).inc()

    def credits_remaining(self, value: int) -> None:
        self._credits.set(value)

    def buffer_size(self, value: int) -> None:
        self._buffer.set(value)

    def kafka_send_errors(self, count: int) -> None:
        self._kafka_errors.inc(count)

    def poll_succeeded(self, unix_seconds: float) -> None:
        self._last_poll.set(unix_seconds)

    def corrected(self, reason: str, count: int) -> None:
        self._corrected.labels(reason).inc(count)

    def batch_error(self) -> None:
        self._batch_errors.inc()

    def recorder_error(self) -> None:
        self._recorder_errors.inc()

    def render(self) -> bytes:
        return generate_latest(self._registry)


class WriterMetrics(Protocol):
    """What the db-writer reports (see db_writer.py)."""

    def batch_done(self, size: int, seconds: float, inserted: int, duplicates: int) -> None: ...
    def dead_lettered(self, reason: str, count: int) -> None: ...
    def consumer_lag(self, partition: int, records: int) -> None: ...
    def store_error(self) -> None: ...
    def poll_succeeded(self, unix_seconds: float) -> None: ...


class PrometheusWriterMetrics:
    def __init__(self, registry: CollectorRegistry) -> None:
        self._registry = registry
        p = "skystream_db_writer_"
        self._batch_size = Histogram(
            p + "batch_size_records",
            "Valid events per database batch",
            buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000),
            registry=registry,
        )
        self._insert_seconds = Histogram(
            p + "insert_seconds",
            "Time to copy and insert one batch",
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
            registry=registry,
        )
        self._inserted = Counter(p + "rows_inserted", "New rows stored", registry=registry)
        self._duplicates = Counter(
            p + "duplicates_skipped", "Events already in the table", registry=registry
        )
        self._dead = Counter(
            p + "dead_lettered",
            "Messages sent to the dead-letter topic",
            ["reason"],
            registry=registry,
        )
        self._lag = Gauge(
            p + "consumer_lag_records",
            "Messages not yet consumed",
            ["partition"],
            registry=registry,
        )
        self._store_errors = Counter(
            p + "retryable_errors", "Database or Kafka errors that were retried", registry=registry
        )
        self._last_poll = Gauge(
            p + "last_successful_poll_timestamp_seconds",
            "Unix time of the last batch (or empty poll) that completed",
            registry=registry,
        )

    def batch_done(self, size: int, seconds: float, inserted: int, duplicates: int) -> None:
        self._batch_size.observe(size)
        self._insert_seconds.observe(seconds)
        self._inserted.inc(inserted)
        self._duplicates.inc(duplicates)

    def dead_lettered(self, reason: str, count: int) -> None:
        self._dead.labels(reason).inc(count)

    def consumer_lag(self, partition: int, records: int) -> None:
        self._lag.labels(str(partition)).set(records)

    def store_error(self) -> None:
        self._store_errors.inc()

    def poll_succeeded(self, unix_seconds: float) -> None:
        self._last_poll.set(unix_seconds)

    def render(self) -> bytes:
        return generate_latest(self._registry)


class PrometheusStateMetrics:
    """Metrics of the state-cache service (see state_cache.py)."""

    def __init__(self, registry: CollectorRegistry) -> None:
        self._registry = registry
        p = "skystream_state_cache_"
        self._applied = Counter(
            p + "reports_applied", "Reports that became the live state", registry=registry
        )
        self._ignored_older = Counter(
            p + "reports_ignored_older",
            "Reports not newer than the stored one",
            registry=registry,
        )
        self._ignored_too_old = Counter(
            p + "reports_ignored_too_old",
            "Reports older than the hash expiry, skipped before reaching Redis",
            registry=registry,
        )
        self._invalid = Counter(
            p + "messages_invalid", "Unusable messages, by reason", ["reason"], registry=registry
        )
        self._batch_seconds = Histogram(
            p + "batch_seconds",
            "Time to decode and apply one batch",
            buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
            registry=registry,
        )
        self._tracked = Gauge(
            p + "aircraft_tracked", "Aircraft in the last-seen set", registry=registry
        )
        self._removed = Counter(
            p + "aircraft_removed", "Aircraft removed by the cleanup task", registry=registry
        )
        self._lag = Gauge(
            p + "consumer_lag_records",
            "Messages not yet consumed",
            ["partition"],
            registry=registry,
        )
        self._errors = Counter(
            p + "retryable_errors", "Redis errors that were retried", registry=registry
        )
        self._last_poll = Gauge(
            p + "last_successful_poll_timestamp_seconds",
            "Unix time of the last batch (or empty poll) that completed",
            registry=registry,
        )

    def applied(self, count: int) -> None:
        self._applied.inc(count)

    def ignored_older(self, count: int) -> None:
        self._ignored_older.inc(count)

    def ignored_too_old(self, count: int) -> None:
        self._ignored_too_old.inc(count)

    def invalid(self, reason: str, count: int) -> None:
        self._invalid.labels(reason).inc(count)

    def batch_seconds(self, seconds: float) -> None:
        self._batch_seconds.observe(seconds)

    def tracked(self, count: int) -> None:
        self._tracked.set(count)

    def removed(self, count: int) -> None:
        self._removed.inc(count)

    def consumer_lag(self, partition: int, records: int) -> None:
        self._lag.labels(str(partition)).set(records)

    def store_error(self) -> None:
        self._errors.inc()

    def poll_succeeded(self, unix_seconds: float) -> None:
        self._last_poll.set(unix_seconds)

    def render(self) -> bytes:
        return generate_latest(self._registry)
