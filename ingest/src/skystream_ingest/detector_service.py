"""The detectors service: Kafka positions.v1 -> DetectorEngine -> Kafka alerts.v1.

Per batch: decode, run every report through the engine, publish the alerts it produced, then
commit the Kafka offsets. Publishing comes first, so a crash can only cause a re-run of the batch,
which produces the same alerts with the same IDs; the alert-writer's upsert makes that harmless.

On start the consumer rewinds to 15 minutes ago (kafka_detect_io.RewindingSource) so the engine
rebuilds each aircraft's recent history before it judges anything new.

Aircraft are forgotten by *stream time* (the newest report time seen), not the wall clock: while
catching up on a backlog, the wall clock is far ahead of the reports being processed, and using it
would wipe the state that the replay is rebuilding.

Run with:  python -m skystream_ingest.detector_service
"""

import asyncio
import logging
import os
import sys
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol, Self

from skystream_ingest.alerts import Alert
from skystream_ingest.clock import Clock, SystemClock
from skystream_ingest.collector import install_signal_handlers
from skystream_ingest.config import ConfigError
from skystream_ingest.db_rows import InvalidMessage, decode
from skystream_ingest.db_writer import CommitFailed, Message, MessageSource
from skystream_ingest.detectors import DetectorEngine
from skystream_ingest.envutil import number
from skystream_ingest.observability import HealthState
from skystream_ingest.retry import Retrier, Stopping, fetch_or_stop

log = logging.getLogger("skystream.detectors")


class AlertSinkUnavailable(Exception):
    """Kafka would not accept the alerts right now. Safe to retry."""


class AlertSink(Protocol):
    async def publish(self, alerts: Sequence[Alert]) -> None:
        """Publish every alert (keyed by aircraft) and return only when Kafka has them."""
        ...

    async def close(self) -> None: ...


class DetectorMetrics(Protocol):
    def reports(self, processed: int, ignored: int) -> None: ...
    def invalid(self, reason: str, count: int) -> None: ...
    def alerts(self, kind: str, status: str, count: int) -> None: ...
    def batch_seconds(self, seconds: float) -> None: ...
    def state(self, aircraft: int, kept_reports: int, rss_bytes: int) -> None: ...
    def forgotten(self, count: int) -> None: ...
    def consumer_lag(self, partition: int, records: int) -> None: ...
    def sink_error(self) -> None: ...
    def poll_succeeded(self, unix_seconds: float) -> None: ...


def process_rss_bytes() -> int:
    """Resident memory of this process (Linux); 0 where it cannot be read."""
    try:
        with open("/proc/self/statm") as statm:
            return int(statm.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except OSError, ValueError, IndexError:
        return 0


@dataclass(frozen=True)
class DetectorSettings:
    bootstrap_servers: str = "localhost:9094"
    positions_topic: str = "positions.v1"
    alerts_topic: str = "alerts.v1"
    group_id: str = "detectors"
    rewind_s: float = 900.0
    batch_size: int = 500
    batch_wait_s: float = 0.2
    expire_interval_s: float = 30.0
    airports_csv: Path = Path("data/ourairports/airports.csv")
    runways_csv: Path = Path("data/ourairports/runways.csv")
    metrics_host: str = "127.0.0.1"
    metrics_port: int = 8003

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Self:
        return cls(
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            positions_topic=env.get("KAFKA_POSITIONS_TOPIC", cls.positions_topic),
            alerts_topic=env.get("KAFKA_ALERTS_TOPIC", cls.alerts_topic),
            group_id=env.get("DETECTORS_GROUP_ID", cls.group_id),
            rewind_s=number(env, "DETECTORS_REWIND_S", 900, 0),
            batch_size=int(number(env, "DETECTORS_BATCH_SIZE", 500, 1)),
            batch_wait_s=number(env, "DETECTORS_BATCH_WAIT_MS", 200, 1) / 1000.0,
            expire_interval_s=number(env, "DETECTORS_EXPIRE_INTERVAL_S", 30, 1),
            airports_csv=Path(env.get("AIRPORTS_CSV", str(cls.airports_csv))),
            runways_csv=Path(env.get("RUNWAYS_CSV", str(cls.runways_csv))),
            metrics_host=env.get("DETECTORS_METRICS_HOST", cls.metrics_host),
            metrics_port=int(number(env, "DETECTORS_METRICS_PORT", 8003, 0)),
        )


class DetectorService:
    def __init__(
        self,
        *,
        source: MessageSource,
        sink: AlertSink,
        engine: DetectorEngine,
        metrics: DetectorMetrics,
        health: HealthState,
        clock: Clock,
        rss: Callable[[], int] = process_rss_bytes,
        batch_size: int = 500,
        batch_wait_s: float = 0.2,
        expire_interval_s: float = 30.0,
    ) -> None:
        self._source = source
        self._sink = sink
        self._engine = engine
        self._metrics = metrics
        self._health = health
        self._clock = clock
        self._rss = rss
        self._batch_size = batch_size
        self._batch_wait_s = batch_wait_s
        self._expire_interval_s = expire_interval_s
        self._stop = asyncio.Event()
        self._retrier = Retrier(clock, self._stop, (AlertSinkUnavailable,), metrics.sink_error)
        self._stream_time: datetime | None = None  # newest report time seen so far
        self._last_expire = clock.monotonic()

    def request_stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        try:
            while not self._stop.is_set():
                messages = await fetch_or_stop(
                    self._source.next_batch(self._batch_size, self._batch_wait_s), self._stop
                )
                if messages is None:
                    break
                await self._process(messages)
        except Stopping:
            log.info("stopping before the current batch was committed; Kafka will redeliver it")
        finally:
            await self._source.close()
            await self._sink.close()

    async def _process(self, messages: list[Message]) -> None:
        started = self._clock.monotonic()
        alerts: list[Alert] = []
        ignored_before = self._engine.ignored_reports
        processed = 0
        for message in messages:
            try:
                event = decode(message.value)
            except InvalidMessage as bad:
                self._metrics.invalid(bad.reason, 1)
                continue
            processed += 1
            if self._stream_time is None or event.t_position > self._stream_time:
                self._stream_time = event.t_position
            alerts.extend(self._engine.process(event))
        ignored = self._engine.ignored_reports - ignored_before
        self._metrics.reports(processed - ignored, ignored)

        if self._expire_due():
            alerts.extend(self._expire())

        if alerts:
            await self._retrier.run(lambda: self._sink.publish(alerts))
            counts = Counter((alert.kind, alert.status) for alert in alerts)
            for (kind, status), count in counts.items():
                self._metrics.alerts(kind, status, count)

        if messages:
            self._metrics.batch_seconds(self._clock.monotonic() - started)
            try:
                await self._source.commit()
            except CommitFailed as error:
                # The alerts are already published; redelivery repeats them harmlessly.
                log.warning("could not commit offsets (%s); continuing", error)
            try:
                for partition, records in (await self._source.lag()).items():
                    self._metrics.consumer_lag(partition, records)
            except Exception:  # lag is a nice-to-have; never let it stop the service
                log.exception("could not read consumer lag")
        self._health.poll_succeeded(self._clock.monotonic())
        self._metrics.poll_succeeded(self._clock.utcnow().timestamp())

    def _expire_due(self) -> bool:
        return (
            self._stream_time is not None
            and self._clock.monotonic() - self._last_expire >= self._expire_interval_s
        )

    def _expire(self) -> list[Alert]:
        assert self._stream_time is not None
        self._last_expire = self._clock.monotonic()
        closed = self._engine.expire(self._stream_time)
        self._metrics.forgotten(len({alert.icao24 for alert in closed}))
        self._metrics.state(self._engine.tracked_aircraft, self._engine.kept_reports(), self._rss())
        return closed


# ------------------------------------------------------------------ the service process


async def main_async(env: Mapping[str, str]) -> None:
    from prometheus_client import CollectorRegistry

    from skystream_ingest.airports import AirportIndex, load_airports
    from skystream_ingest.detect_metrics import PrometheusDetectorMetrics
    from skystream_ingest.kafka_detect_io import KafkaAlertSink, RewindingSource
    from skystream_ingest.observability import ObservabilityServer

    settings = DetectorSettings.from_env(env)
    for path in (settings.airports_csv, settings.runways_csv):
        if not path.is_file():
            raise ConfigError(
                f"{path} not found: download airports.csv and runways.csv from OurAirports "
                "(see docs/progress.md) or set AIRPORTS_CSV and RUNWAYS_CSV"
            )
    airports = load_airports(settings.airports_csv, settings.runways_csv)
    log.info("loaded %d airports with paved runways", len(airports))

    clock = SystemClock()
    metrics = PrometheusDetectorMetrics(CollectorRegistry())
    health = HealthState(started_at=clock.monotonic(), max_age_s=120.0)
    service = DetectorService(
        source=RewindingSource(
            settings.bootstrap_servers,
            settings.positions_topic,
            settings.group_id,
            rewind_s=settings.rewind_s,
            now=time.time,
        ),
        sink=KafkaAlertSink(settings.bootstrap_servers, settings.alerts_topic),
        engine=DetectorEngine(AirportIndex(airports)),
        metrics=metrics,
        health=health,
        clock=clock,
        batch_size=settings.batch_size,
        batch_wait_s=settings.batch_wait_s,
        expire_interval_s=settings.expire_interval_s,
    )
    server = ObservabilityServer(
        metrics.render, health, clock.monotonic, settings.metrics_host, settings.metrics_port
    )
    await server.start()
    remove_handlers = install_signal_handlers(service)
    log.info(
        "detectors started: kafka=%s in=%s out=%s group=%s rewind=%.0fs metrics=%s:%d",
        settings.bootstrap_servers,
        settings.positions_topic,
        settings.alerts_topic,
        settings.group_id,
        settings.rewind_s,
        settings.metrics_host,
        server.port,
    )
    try:
        await service.run()
    finally:
        remove_handlers()
        await server.stop()
        log.info("detectors stopped")


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        asyncio.run(main_async(os.environ))
    except ConfigError as error:
        log.error("configuration problem: %s", error)
        return 2
    return 0


if __name__ == "__main__":
    # Start the imported copy of this file, not this one: see tests/test_run_as_module.py.
    from skystream_ingest import detector_service

    sys.exit(detector_service.main())
