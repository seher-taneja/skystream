"""The collector service: OpenSky -> clean -> Kafka, with metrics, health and clean shutdown.

Run with:  python -m skystream_ingest.collector
"""

import asyncio
import contextlib
import logging
import os
import signal
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, Self

from skystream_ingest.cleaning import Cleaner
from skystream_ingest.clock import Clock, SystemClock
from skystream_ingest.config import ConfigError, OpenSkyConfig
from skystream_ingest.events import PositionEvent
from skystream_ingest.observability import HealthState
from skystream_ingest.publisher import BufferedPublisher
from skystream_ingest.recorder import EventRecorder
from skystream_ingest.sources import Batch, SourceAdapter

if TYPE_CHECKING:
    from skystream_ingest.metrics import CollectorMetrics

log = logging.getLogger("skystream.collector")


@dataclass(frozen=True)
class CollectorSettings:
    bootstrap_servers: str = "localhost:9094"  # from the Mac; containers use kafka:9092
    topic: str = "positions.v1"
    metrics_host: str = "127.0.0.1"
    metrics_port: int = 8000
    record_dir: Path | None = None  # set RECORD_DIR to also record events to files

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Self:
        raw_port = env.get("COLLECTOR_METRICS_PORT", "8000")
        try:
            port = int(raw_port)
        except ValueError:
            raise ConfigError(
                f"COLLECTOR_METRICS_PORT must be a whole number, got {raw_port!r}"
            ) from None
        return cls(
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            topic=env.get("KAFKA_POSITIONS_TOPIC", cls.topic),
            metrics_host=env.get("COLLECTOR_METRICS_HOST", cls.metrics_host),
            metrics_port=port,
            record_dir=Path(env["RECORD_DIR"]) if env.get("RECORD_DIR") else None,
        )


class Collector:
    def __init__(
        self,
        *,
        source: SourceAdapter,
        cleaner: Cleaner,
        publisher: BufferedPublisher,
        metrics: CollectorMetrics,
        health: HealthState,
        clock: Clock,
        recorder: EventRecorder | None = None,
    ) -> None:
        self._source = source
        self._cleaner = cleaner
        self._publisher = publisher
        self._metrics = metrics
        self._health = health
        self._clock = clock
        self._recorder = recorder
        self._stop = asyncio.Event()
        self._idle = asyncio.Event()
        self._idle.set()

    def request_stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        consume = asyncio.create_task(self._consume())
        stopper = asyncio.create_task(self._stop.wait())
        try:
            await asyncio.wait({consume, stopper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopper.cancel()
            if not consume.done():
                await self._idle.wait()  # let a batch that is mid-send finish first
                consume.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await consume
            self._close_recorder()
            lost = await self._publisher.close()
            if lost:
                log.error("shutdown: %d records could not be delivered to Kafka", lost)
        if not consume.cancelled() and (error := consume.exception()) is not None:
            raise error

    def _close_recorder(self) -> None:
        if self._recorder is None:
            return
        try:
            self._recorder.close()
        except OSError:
            log.exception("could not close the recording file cleanly")

    async def _consume(self) -> None:
        async for batch in self._source.batches():
            self._idle.clear()
            try:
                await self._handle(batch)
            except Exception:
                # One bad batch must not stop the service. Log the traceback, count it, go on.
                log.exception("unexpected error while handling a batch; skipping it")
                self._metrics.batch_error()
            finally:
                self._idle.set()
            if self._stop.is_set():
                return

    def _record(self, events: Sequence[PositionEvent]) -> None:
        if self._recorder is None:
            return
        try:
            self._recorder.record(events)
        except OSError:
            # A full disk must not stop live publishing; count it so it shows on the dashboard.
            log.exception("could not write to the recording file")
            self._metrics.recorder_error()

    async def _handle(self, batch: Batch) -> None:
        metrics = self._metrics
        for reason, count in batch.dropped.items():
            metrics.dropped(reason, count)
        for reason, count in batch.corrected.items():
            metrics.corrected(reason, count)
        cleaned = self._cleaner.clean(batch.events)
        for reason, count in cleaned.dropped.items():
            metrics.dropped(reason, count)
        self._record(cleaned.events)
        result = await self._publisher.publish(cleaned.events)
        for reason, count in result.dropped.items():
            metrics.dropped(reason, count)
        if result.delivered:
            metrics.published(batch.source, result.delivered)
        if result.failed:
            metrics.kafka_send_errors(result.failed)
        metrics.buffer_size(result.buffered)
        if batch.credits_remaining is not None:
            metrics.credits_remaining(batch.credits_remaining)
        metrics.poll_succeeded(self._clock.utcnow().timestamp())
        self._health.poll_succeeded(self._clock.monotonic())
        log.info(
            "%s/%s: %d reports, %d published, %d dropped, %d buffered",
            batch.source,
            batch.tier,
            len(batch.events),
            result.delivered,
            sum(batch.dropped.values()) + sum(cleaned.dropped.values()),
            result.buffered,
        )


class Stoppable(Protocol):
    def request_stop(self) -> None: ...


def install_signal_handlers(collector: Stoppable) -> Callable[[], None]:
    """SIGTERM (docker stop) and SIGINT (Ctrl-C) ask the service to finish and exit."""
    loop = asyncio.get_running_loop()
    signals = (signal.SIGTERM, signal.SIGINT)
    for sig in signals:
        loop.add_signal_handler(sig, collector.request_stop)

    def remove() -> None:
        for sig in signals:
            loop.remove_signal_handler(sig)

    return remove


async def main_async(env: Mapping[str, str]) -> None:
    # Imported here so the unit tests do not need these libraries' network-facing parts.
    from prometheus_client import CollectorRegistry

    from skystream_ingest.httpx_client import HttpxClient
    from skystream_ingest.kafka_sink import AiokafkaSink
    from skystream_ingest.metrics import PrometheusMetrics
    from skystream_ingest.observability import ObservabilityServer
    from skystream_ingest.opensky import OpenSkyClient, OpenSkySource
    from skystream_ingest.recorder import HourlyRecorder

    settings = CollectorSettings.from_env(env)
    opensky_config = OpenSkyConfig.from_env(env)
    clock = SystemClock()
    metrics = PrometheusMetrics(CollectorRegistry())
    health = HealthState(started_at=clock.monotonic())
    http = HttpxClient()
    source = OpenSkySource(
        OpenSkyClient(http, opensky_config, clock), opensky_config, clock, observer=metrics.poll
    )
    recorder = HourlyRecorder(settings.record_dir, clock) if settings.record_dir else None
    collector = Collector(
        source=source,
        cleaner=Cleaner(),
        publisher=BufferedPublisher(
            AiokafkaSink(settings.bootstrap_servers, settings.topic), clock
        ),
        metrics=metrics,
        health=health,
        clock=clock,
        recorder=recorder,
    )
    server = ObservabilityServer(
        metrics.render, health, clock.monotonic, settings.metrics_host, settings.metrics_port
    )
    await server.start()
    remove_handlers = install_signal_handlers(collector)
    log.info(
        "collector started: kafka=%s topic=%s metrics=%s:%d recording=%s",
        settings.bootstrap_servers,
        settings.topic,
        settings.metrics_host,
        server.port,
        settings.record_dir or "off",
    )
    try:
        await collector.run()
    finally:
        remove_handlers()
        await server.stop()
        await http.aclose()
        log.info("collector stopped")


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        asyncio.run(main_async(os.environ))
    except ConfigError as error:
        log.error("configuration problem: %s", error)  # names settings, never their values
        return 2
    return 0


if __name__ == "__main__":
    # Start the imported copy of this file, not this one: see tests/test_run_as_module.py.
    from skystream_ingest import collector

    sys.exit(collector.main())
