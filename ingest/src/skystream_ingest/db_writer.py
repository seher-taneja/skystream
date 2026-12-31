"""The database writer: Kafka positions.v1 -> TimescaleDB, at-least-once with idempotent writes.

Per batch (up to 1,000 messages or 500 ms):
  1. messages that are not valid events go to positions.dlq, untouched;
  2. valid events are copied into the database in one transaction
     (temporary table + INSERT ... ON CONFLICT DO NOTHING, see pg_store.py);
  3. ONLY THEN are the Kafka offsets committed.
A crash anywhere before step 3 means Kafka redelivers the batch, and the unique key
(icao24, t_position) turns the second insert into a no-op. Nothing is lost, nothing doubles.

Run with:  python -m skystream_ingest.db_writer
"""

import asyncio
import contextlib
import functools
import logging
import os
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Protocol, Self, TypeVar

from skystream_ingest.clock import Clock, SystemClock
from skystream_ingest.collector import install_signal_handlers
from skystream_ingest.config import ConfigError
from skystream_ingest.db_rows import InvalidMessage, Row, decode, row_from_event
from skystream_ingest.events import PositionEvent
from skystream_ingest.observability import HealthState

log = logging.getLogger("skystream.db_writer")

T = TypeVar("T")

BACKOFF_START_S = 1.0
BACKOFF_MAX_S = 30.0
SLEEP_SLICE_S = 1.0  # sleep in slices so a shutdown request is noticed quickly


# ------------------------------------------------------------------ things the writer talks to


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes


class StoreUnavailable(Exception):
    """The database cannot be reached right now. Safe to retry."""


class StoreRejected(Exception):
    """The database refused the data itself (bad value, constraint). Retrying cannot help."""


class DeadLettersUnavailable(Exception):
    """Kafka would not accept a dead-letter message. Safe to retry."""


class CommitFailed(Exception):
    """Offsets could not be committed (for example a group rebalance). Redelivery is harmless."""


class MessageSource(Protocol):
    async def next_batch(self, max_records: int, max_wait_s: float) -> list[Message]: ...
    async def commit(self) -> None: ...
    async def lag(self) -> dict[int, int]: ...
    async def close(self) -> None: ...


class Store(Protocol):
    async def insert(self, rows: Sequence[Row]) -> int:
        """Insert rows, ignoring ones that already exist. Returns how many were new."""
        ...

    async def close(self) -> None: ...


class DeadLetters(Protocol):
    async def send(self, message: Message, reason: str) -> None: ...
    async def close(self) -> None: ...


class WriterMetrics(Protocol):
    def batch_done(self, size: int, seconds: float, inserted: int, duplicates: int) -> None: ...
    def dead_lettered(self, reason: str, count: int) -> None: ...
    def consumer_lag(self, partition: int, records: int) -> None: ...
    def store_error(self) -> None: ...
    def poll_succeeded(self, unix_seconds: float) -> None: ...


class _Stopping(Exception):
    """Internal: shutdown was requested while waiting to retry."""


# ------------------------------------------------------------------ settings


def _whole_number(env: Mapping[str, str], name: str, default: int, minimum: int) -> int:
    raw = env.get(name, str(default))
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a whole number, got {raw!r}") from None
    if value < minimum:
        raise ConfigError(f"{name} must be at least {minimum}, got {value}")
    return value


@dataclass(frozen=True)
class WriterSettings:
    postgres_user: str
    postgres_password: str = field(repr=False)
    postgres_db: str
    bootstrap_servers: str = "localhost:9094"
    topic: str = "positions.v1"
    dlq_topic: str = "positions.dlq"
    group_id: str = "db-writer"
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    batch_size: int = 1000
    batch_wait_s: float = 0.5
    metrics_host: str = "127.0.0.1"
    metrics_port: int = 8001

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Self:
        names = ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB")
        missing = [n for n in names if not env.get(n)]
        if missing:
            raise ConfigError("missing required settings: " + ", ".join(missing))
        return cls(
            postgres_user=env["POSTGRES_USER"],
            postgres_password=env["POSTGRES_PASSWORD"],
            postgres_db=env["POSTGRES_DB"],
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
            topic=env.get("KAFKA_POSITIONS_TOPIC", "positions.v1"),
            dlq_topic=env.get("KAFKA_DLQ_TOPIC", "positions.dlq"),
            group_id=env.get("KAFKA_GROUP_ID", "db-writer"),
            postgres_host=env.get("POSTGRES_HOST", "localhost"),
            postgres_port=_whole_number(env, "POSTGRES_PORT", 5432, 1),
            batch_size=_whole_number(env, "WRITER_BATCH_SIZE", 1000, 1),
            batch_wait_s=_whole_number(env, "WRITER_BATCH_WAIT_MS", 500, 1) / 1000.0,
            metrics_host=env.get("WRITER_METRICS_HOST", "127.0.0.1"),
            metrics_port=_whole_number(env, "WRITER_METRICS_PORT", 8001, 0),
        )


# ------------------------------------------------------------------ the writer


class DbWriter:
    def __init__(
        self,
        *,
        source: MessageSource,
        store: Store,
        dead_letters: DeadLetters,
        metrics: WriterMetrics,
        health: HealthState,
        clock: Clock,
        batch_size: int = 1000,
        batch_wait_s: float = 0.5,
    ) -> None:
        self._source = source
        self._store = store
        self._dead_letters = dead_letters
        self._metrics = metrics
        self._health = health
        self._clock = clock
        self._batch_size = batch_size
        self._batch_wait_s = batch_wait_s
        self._stop = asyncio.Event()

    def request_stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        try:
            while not self._stop.is_set():
                messages = await self._fetch()
                if messages is None:
                    break
                await self._process(messages)
        except _Stopping:
            log.info("stopping before the current batch was committed; Kafka will redeliver it")
        finally:
            await self._source.close()
            await self._store.close()
            await self._dead_letters.close()

    async def _fetch(self) -> list[Message] | None:
        """Next batch, or None if shutdown was requested while waiting for it."""
        fetch = asyncio.ensure_future(self._source.next_batch(self._batch_size, self._batch_wait_s))
        stopper = asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait({fetch, stopper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopper.cancel()
        if not fetch.done():
            fetch.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await fetch
            return None
        return fetch.result()

    async def _process(self, messages: list[Message]) -> None:
        if not messages:
            self._health.poll_succeeded(self._clock.monotonic())
            self._metrics.poll_succeeded(self._clock.utcnow().timestamp())
            return

        valid: list[tuple[Message, PositionEvent]] = []
        for message in messages:
            try:
                valid.append((message, decode(message.value)))
            except InvalidMessage as bad:
                await self._dead_letter(message, bad.reason)

        if valid:
            started = self._clock.monotonic()
            inserted = await self._insert(valid)
            self._metrics.batch_done(
                len(valid),
                self._clock.monotonic() - started,
                inserted,
                len(valid) - inserted,
            )

        try:
            await self._source.commit()
        except CommitFailed as error:
            # The rows are already stored. The next successful commit covers these offsets,
            # and if we are replaced, redelivery is harmless because inserts are idempotent.
            log.warning("could not commit offsets (%s); continuing", error)

        self._health.poll_succeeded(self._clock.monotonic())
        self._metrics.poll_succeeded(self._clock.utcnow().timestamp())
        try:
            for partition, records in (await self._source.lag()).items():
                self._metrics.consumer_lag(partition, records)
        except Exception:  # lag is a nice-to-have; never let it stop the writer
            log.exception("could not read consumer lag")

    async def _insert(self, valid: list[tuple[Message, PositionEvent]]) -> int:
        rows = [row_from_event(event) for _, event in valid]
        try:
            return await self._retry(lambda: self._store.insert(rows))
        except StoreRejected as error:
            log.warning(
                "database rejected a batch of %d (%s); trying rows one by one", len(rows), error
            )
        # Slow path: find the rows the database refuses, dead-letter them, keep the rest.
        inserted = 0
        for (message, _), row in zip(valid, rows, strict=True):
            try:
                inserted += await self._retry(functools.partial(self._store.insert, [row]))
            except StoreRejected:
                await self._dead_letter(message, "database_rejected")
        return inserted

    async def _dead_letter(self, message: Message, reason: str) -> None:
        await self._retry(lambda: self._dead_letters.send(message, reason))
        self._metrics.dead_lettered(reason, 1)

    async def _retry(self, operation: Callable[[], Awaitable[T]]) -> T:
        """Retry on 'try again later' errors, with growing pauses, until shutdown is requested."""
        delay = BACKOFF_START_S
        while True:
            if self._stop.is_set():
                raise _Stopping
            try:
                return await operation()
            except (StoreUnavailable, DeadLettersUnavailable) as error:
                self._metrics.store_error()
                log.warning("%s; retrying in %.0f s", error, delay)
            remaining = delay
            while remaining > 0 and not self._stop.is_set():
                step = min(SLEEP_SLICE_S, remaining)
                await self._clock.sleep(step)
                await asyncio.sleep(0)  # let other tasks (and a shutdown request) run
                remaining -= step
            delay = min(delay * 2, BACKOFF_MAX_S)


# ------------------------------------------------------------------ the service


async def main_async(env: Mapping[str, str]) -> None:
    from prometheus_client import CollectorRegistry

    from skystream_ingest.kafka_io import AiokafkaDeadLetters, AiokafkaSource
    from skystream_ingest.metrics import PrometheusWriterMetrics
    from skystream_ingest.observability import ObservabilityServer
    from skystream_ingest.pg_store import AsyncpgStore

    settings = WriterSettings.from_env(env)
    clock = SystemClock()
    metrics = PrometheusWriterMetrics(CollectorRegistry())
    # Unhealthy if neither a batch nor an empty poll completed for 2 minutes (database down).
    health = HealthState(started_at=clock.monotonic(), max_age_s=120.0)
    writer = DbWriter(
        source=AiokafkaSource(settings.bootstrap_servers, settings.topic, settings.group_id),
        store=AsyncpgStore(
            host=settings.postgres_host,
            port=settings.postgres_port,
            user=settings.postgres_user,
            password=settings.postgres_password,
            database=settings.postgres_db,
        ),
        dead_letters=AiokafkaDeadLetters(settings.bootstrap_servers, settings.dlq_topic),
        metrics=metrics,
        health=health,
        clock=clock,
        batch_size=settings.batch_size,
        batch_wait_s=settings.batch_wait_s,
    )
    server = ObservabilityServer(
        metrics.render, health, clock.monotonic, settings.metrics_host, settings.metrics_port
    )
    await server.start()
    remove_handlers = install_signal_handlers(writer)
    log.info(
        "db-writer started: kafka=%s topic=%s group=%s postgres=%s:%d/%s metrics=%s:%d",
        settings.bootstrap_servers,
        settings.topic,
        settings.group_id,
        settings.postgres_host,
        settings.postgres_port,
        settings.postgres_db,
        settings.metrics_host,
        server.port,
    )
    try:
        await writer.run()
    finally:
        remove_handlers()
        await server.stop()
        log.info("db-writer stopped")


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
    from skystream_ingest import db_writer

    sys.exit(db_writer.main())
