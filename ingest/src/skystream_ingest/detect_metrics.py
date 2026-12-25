"""Prometheus metrics for the detectors and the alert-writer."""

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

BATCH_BUCKETS = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5)


class PrometheusDetectorMetrics:
    """skystream_detectors_*"""

    def __init__(self, registry: CollectorRegistry) -> None:
        self._registry = registry
        p = "skystream_detectors_"
        self._processed = Counter(
            p + "reports_processed", "Reports run through the rules", registry=registry
        )
        self._ignored = Counter(
            p + "reports_ignored",
            "Reports not newer than the newest for that aircraft",
            registry=registry,
        )
        self._invalid = Counter(
            p + "messages_invalid", "Unusable messages, by reason", ["reason"], registry=registry
        )
        self._alerts = Counter(
            p + "alerts_published",
            "Alert records published",
            ["kind", "status"],
            registry=registry,
        )
        self._batch = Histogram(
            p + "batch_seconds",
            "Time to process and publish one batch",
            buckets=BATCH_BUCKETS,
            registry=registry,
        )
        self._aircraft = Gauge(
            p + "aircraft_tracked", "Aircraft with state in memory", registry=registry
        )
        self._kept = Gauge(
            p + "history_reports", "Reports held in the per-aircraft histories", registry=registry
        )
        self._rss = Gauge(
            p + "process_resident_memory_bytes",
            "Resident memory of the process",
            registry=registry,
        )
        self._forgotten = Counter(
            p + "aircraft_forgotten", "Aircraft dropped after 6 minutes unseen", registry=registry
        )
        self._lag = Gauge(
            p + "consumer_lag_records",
            "Messages not yet consumed",
            ["partition"],
            registry=registry,
        )
        self._errors = Counter(
            p + "retryable_errors", "Kafka publish errors that were retried", registry=registry
        )
        self._last_poll = Gauge(
            p + "last_successful_poll_timestamp_seconds",
            "Unix time of the last batch (or empty poll) that completed",
            registry=registry,
        )

    def reports(self, processed: int, ignored: int) -> None:
        self._processed.inc(processed)
        self._ignored.inc(ignored)

    def invalid(self, reason: str, count: int) -> None:
        self._invalid.labels(reason).inc(count)

    def alerts(self, kind: str, status: str, count: int) -> None:
        self._alerts.labels(kind, status).inc(count)

    def batch_seconds(self, seconds: float) -> None:
        self._batch.observe(seconds)

    def state(self, aircraft: int, kept_reports: int, rss_bytes: int) -> None:
        self._aircraft.set(aircraft)
        self._kept.set(kept_reports)
        self._rss.set(rss_bytes)

    def forgotten(self, count: int) -> None:
        self._forgotten.inc(count)

    def consumer_lag(self, partition: int, records: int) -> None:
        self._lag.labels(str(partition)).set(records)

    def sink_error(self) -> None:
        self._errors.inc()

    def poll_succeeded(self, unix_seconds: float) -> None:
        self._last_poll.set(unix_seconds)

    def render(self) -> bytes:
        return generate_latest(self._registry)


class PrometheusAlertWriterMetrics:
    """skystream_alert_writer_*"""

    def __init__(self, registry: CollectorRegistry) -> None:
        self._registry = registry
        p = "skystream_alert_writer_"
        self._applied = Counter(
            p + "alerts_applied", "Alert records that changed the table", registry=registry
        )
        self._stale = Counter(
            p + "alerts_ignored_stale",
            "Alert records older than the stored state",
            registry=registry,
        )
        self._dead = Counter(
            p + "dead_lettered",
            "Messages sent to the dead-letter topic",
            ["reason"],
            registry=registry,
        )
        self._batch = Histogram(
            p + "batch_seconds",
            "Time to upsert one batch",
            buckets=BATCH_BUCKETS,
            registry=registry,
        )
        self._lag = Gauge(
            p + "consumer_lag_records",
            "Messages not yet consumed",
            ["partition"],
            registry=registry,
        )
        self._errors = Counter(
            p + "retryable_errors",
            "Database or Kafka errors that were retried",
            registry=registry,
        )
        self._last_poll = Gauge(
            p + "last_successful_poll_timestamp_seconds",
            "Unix time of the last batch (or empty poll) that completed",
            registry=registry,
        )

    def batch_done(self, seconds: float, applied: int, stale: int) -> None:
        self._batch.observe(seconds)
        self._applied.inc(applied)
        self._stale.inc(stale)

    def dead_lettered(self, reason: str, count: int) -> None:
        self._dead.labels(reason).inc(count)

    def consumer_lag(self, partition: int, records: int) -> None:
        self._lag.labels(str(partition)).set(records)

    def store_error(self) -> None:
        self._errors.inc()

    def poll_succeeded(self, unix_seconds: float) -> None:
        self._last_poll.set(unix_seconds)

    def render(self) -> bytes:
        return generate_latest(self._registry)
