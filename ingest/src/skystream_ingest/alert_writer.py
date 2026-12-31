"""The alert-writer service: Kafka alerts.v1 -> the alerts table in TimescaleDB.

Every alert record is an upsert by alert_id that only moves an alert forward (see pg_alert_store),
so duplicates, replays after a restart and out-of-order delivery all leave the right final state.
Unusable messages go to the dead-letter topic with a header saying why, like the db-writer.

Run with:  python -m skystream_ingest.alert_writer
"""

import asyncio
import functools
import json
import logging
import os
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Protocol, Self

from skystream_ingest.alerts import Alert
from skystream_ingest.clock import Clock, SystemClock
from skystream_ingest.collector import install_signal_handlers
from skystream_ingest.config import ConfigError
from skystream_ingest.db_rows import InvalidMessage
from skystream_ingest.db_writer import (
    CommitFailed,
    DeadLetters,
    DeadLettersUnavailable,
    Message,
    MessageSource,
    StoreRejected,
    StoreUnavailable,
)
from skystream_ingest.envutil import number
from skystream_ingest.observability import HealthState
from skystream_ingest.retry import Retrier, Stopping, fetch_or_stop
from skystream_ingest.schema import alert_violations

log = logging.getLogger("skystream.alert_writer")


class AlertStore(Protocol):
    async def upsert(self, alerts: Sequence[Alert]) -> int:
        """Apply the alerts in order. Returns how many changed the table (the rest were stale)."""
        ...

    async def close(self) -> None: ...


class AlertWriterMetrics(Protocol):
    def batch_done(self, seconds: float, applied: int, stale: int) -> None: ...
    def dead_lettered(self, reason: str, count: int) -> None: ...
    def consumer_lag(self, partition: int, records: int) -> None: ...
    def store_error(self) -> None: ...
    def poll_succeeded(self, unix_seconds: float) -> None: ...


def decode_alert(value: bytes) -> Alert:
    """Parse and validate one message value against alert.v1."""
    try:
        data = json.loads(value)
    except ValueError:  # includes bad UTF-8 and empty input
        raise InvalidMessage("not_json") from None
    if not isinstance(data, dict):
        raise InvalidMessage("not_an_object")
    violations = alert_violations(data)
    if violations:
        raise InvalidMessage(f"invalid_{violations[0].field}")
    try:
        return Alert.from_dict(data)
    except ValueError, TypeError, KeyError:
        raise InvalidMessage("invalid_value") from None


@dataclass(frozen=True)
class AlertWriterSettings:
    postgres_user: str
    postgres_password: str = field(repr=False)
    postgres_db: str
    bootstrap_servers: str = "localhost:9094"
    topic: str = "alerts.v1"
    dlq_topic: str = "positions.dlq"  # shared dead-letter topic; headers name the source topic
    group_id: str = "alert-writer"
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    batch_size: int = 200
    batch_wait_s: float = 0.5
    metrics_host: str = "127.0.0.1"
    metrics_port: int = 8004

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
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            topic=env.get("KAFKA_ALERTS_TOPIC", cls.topic),
            dlq_topic=env.get("KAFKA_DLQ_TOPIC", cls.dlq_topic),
            group_id=env.get("ALERT_WRITER_GROUP_ID", cls.group_id),
            postgres_host=env.get("POSTGRES_HOST", cls.postgres_host),
            postgres_port=int(number(env, "POSTGRES_PORT", 5432, 1)),
            batch_size=int(number(env, "ALERT_WRITER_BATCH_SIZE", 200, 1)),
            batch_wait_s=number(env, "ALERT_WRITER_BATCH_WAIT_MS", 500, 1) / 1000.0,
            metrics_host=env.get("ALERT_WRITER_METRICS_HOST", cls.metrics_host),
            metrics_port=int(number(env, "ALERT_WRITER_METRICS_PORT", 8004, 0)),
        )


class AlertWriter:
    def __init__(
        self,
        *,
        source: MessageSource,
        store: AlertStore,
        dead_letters: DeadLetters,
        metrics: AlertWriterMetrics,
        health: HealthState,
        clock: Clock,
        batch_size: int = 200,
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
        self._retrier = Retrier(
            clock, self._stop, (StoreUnavailable, DeadLettersUnavailable), metrics.store_error
        )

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
            await self._store.close()
            await self._dead_letters.close()

    async def _process(self, messages: list[Message]) -> None:
        if messages:
            valid: list[tuple[Message, Alert]] = []
            for message in messages:
                try:
                    valid.append((message, decode_alert(message.value)))
                except InvalidMessage as bad:
                    await self._dead_letter(message, bad.reason)
            if valid:
                started = self._clock.monotonic()
                applied = await self._upsert(valid)
                self._metrics.batch_done(
                    self._clock.monotonic() - started, applied, len(valid) - applied
                )
            try:
                await self._source.commit()
            except CommitFailed as error:
                log.warning("could not commit offsets (%s); continuing", error)
            try:
                for partition, records in (await self._source.lag()).items():
                    self._metrics.consumer_lag(partition, records)
            except Exception:  # lag is a nice-to-have; never let it stop the writer
                log.exception("could not read consumer lag")
        self._health.poll_succeeded(self._clock.monotonic())
        self._metrics.poll_succeeded(self._clock.utcnow().timestamp())

    async def _upsert(self, valid: list[tuple[Message, Alert]]) -> int:
        alerts = [alert for _, alert in valid]
        try:
            return await self._retrier.run(lambda: self._store.upsert(alerts))
        except StoreRejected as error:
            log.warning("database rejected %d alerts (%s); trying one by one", len(alerts), error)
        applied = 0
        for message, alert in valid:
            try:
                applied += await self._retrier.run(functools.partial(self._store.upsert, [alert]))
            except StoreRejected:
                await self._dead_letter(message, "database_rejected")
        return applied

    async def _dead_letter(self, message: Message, reason: str) -> None:
        await self._retrier.run(lambda: self._dead_letters.send(message, reason))
        self._metrics.dead_lettered(reason, 1)


async def main_async(env: Mapping[str, str]) -> None:
    from prometheus_client import CollectorRegistry

    from skystream_ingest.detect_metrics import PrometheusAlertWriterMetrics
    from skystream_ingest.kafka_io import AiokafkaDeadLetters, AiokafkaSource
    from skystream_ingest.observability import ObservabilityServer
    from skystream_ingest.pg_alert_store import AsyncpgAlertStore

    settings = AlertWriterSettings.from_env(env)
    clock = SystemClock()
    metrics = PrometheusAlertWriterMetrics(CollectorRegistry())
    health = HealthState(started_at=clock.monotonic(), max_age_s=120.0)
    writer = AlertWriter(
        source=AiokafkaSource(settings.bootstrap_servers, settings.topic, settings.group_id),
        store=AsyncpgAlertStore(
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
        "alert-writer started: kafka=%s topic=%s group=%s postgres=%s:%d/%s metrics=%s:%d",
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
        log.info("alert-writer stopped")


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
    from skystream_ingest import alert_writer

    sys.exit(alert_writer.main())
