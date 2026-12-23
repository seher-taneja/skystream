"""Prometheus metrics for the collector (prometheus-client)."""

from typing import Protocol

from prometheus_client import CollectorRegistry, Counter, Gauge, generate_latest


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
