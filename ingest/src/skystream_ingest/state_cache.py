"""The state-cache service: Kafka positions.v1 -> the latest state of every aircraft in Redis.

Per batch: decode, drop events too old to matter, apply the rest to Redis (each one atomically,
only if newer than what is stored), then commit the Kafka offsets. Re-applying a batch after a
crash is harmless because an event that is not newer than the stored one changes nothing.
A second task removes aircraft not seen for 6 minutes from the GEO and last-seen sets.

Run with:  python -m skystream_ingest.state_cache
"""

import asyncio
import contextlib
import logging
import os
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol, Self

from skystream_ingest.clock import Clock, SystemClock
from skystream_ingest.collector import install_signal_handlers
from skystream_ingest.config import ConfigError
from skystream_ingest.db_rows import InvalidMessage, decode
from skystream_ingest.db_writer import CommitFailed, Message, MessageSource
from skystream_ingest.events import PositionEvent
from skystream_ingest.observability import HealthState
from skystream_ingest.retry import Retrier, Stopping, fetch_or_stop
from skystream_ingest.timestamps import format_utc

log = logging.getLogger("skystream.state_cache")


# ------------------------------------------------------------------ the pieces it talks to


class StateStoreUnavailable(Exception):
    """Redis cannot be reached right now. Safe to retry."""


@dataclass(frozen=True)
class ApplyResult:
    applied: int  # reports that were newer and are now the live state
    ignored: int  # reports that were not newer than what Redis already held


class StateStore(Protocol):
    async def apply(self, events: Sequence[PositionEvent]) -> ApplyResult: ...
    async def cleanup(self, cutoff_ms: int) -> int:
        """Remove aircraft last seen before cutoff_ms. Returns how many were removed."""
        ...

    async def tracked(self) -> int: ...
    async def close(self) -> None: ...


class StateMetrics(Protocol):
    def applied(self, count: int) -> None: ...
    def ignored_older(self, count: int) -> None: ...
    def ignored_too_old(self, count: int) -> None: ...
    def invalid(self, reason: str, count: int) -> None: ...
    def batch_seconds(self, seconds: float) -> None: ...
    def tracked(self, count: int) -> None: ...
    def removed(self, count: int) -> None: ...
    def consumer_lag(self, partition: int, records: int) -> None: ...
    def store_error(self) -> None: ...
    def poll_succeeded(self, unix_seconds: float) -> None: ...


# ------------------------------------------------------------------ what is stored


def hash_fields(event: PositionEvent) -> list[str]:
    """Flat [field, value, field, value, ...] for the aircraft hash. Missing values are left out."""
    candidates: list[tuple[str, object | None]] = [
        ("icao24", event.icao24),
        ("callsign", event.callsign),
        ("source", event.source),
        ("position_source", event.position_source),
        ("lat", event.lat),
        ("lon", event.lon),
        ("alt_baro_ft", event.alt_baro_ft),
        ("alt_geo_ft", event.alt_geo_ft),
        ("gs_kt", event.gs_kt),
        ("track_deg", event.track_deg),
        ("vrate_fpm", event.vrate_fpm),
        ("on_ground", int(event.on_ground)),
        ("squawk", event.squawk),
        ("t_position", format_utc(event.t_position)),
        ("t_received", format_utc(event.t_received)),
    ]
    flat: list[str] = []
    for name, value in candidates:
        if value is not None:
            flat += [name, str(value)]
    return flat


# ------------------------------------------------------------------ settings


def _number(env: Mapping[str, str], name: str, default: float, minimum: float) -> float:
    raw = env.get(name, str(default))
    try:
        value = float(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from None
    if value < minimum:
        raise ConfigError(f"{name} must be at least {minimum:g}, got {value:g}")
    return value


@dataclass(frozen=True)
class StateCacheSettings:
    bootstrap_servers: str = "localhost:9094"
    topic: str = "positions.v1"
    group_id: str = "state-cache"
    redis_host: str = "localhost"
    redis_port: int = 6379
    batch_size: int = 500
    batch_wait_s: float = 0.2
    ttl_s: float = 360.0
    cleanup_interval_s: float = 30.0
    metrics_host: str = "127.0.0.1"
    metrics_port: int = 8002

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Self:
        return cls(
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            topic=env.get("KAFKA_POSITIONS_TOPIC", cls.topic),
            group_id=env.get("STATE_CACHE_GROUP_ID", cls.group_id),
            redis_host=env.get("REDIS_HOST", cls.redis_host),
            redis_port=int(_number(env, "REDIS_PORT", 6379, 1)),
            batch_size=int(_number(env, "STATE_BATCH_SIZE", 500, 1)),
            batch_wait_s=_number(env, "STATE_BATCH_WAIT_MS", 200, 1) / 1000.0,
            ttl_s=_number(env, "STATE_TTL_S", 360, 1),
            cleanup_interval_s=_number(env, "STATE_CLEANUP_INTERVAL_S", 30, 1),
            metrics_host=env.get("STATE_METRICS_HOST", cls.metrics_host),
            metrics_port=int(_number(env, "STATE_METRICS_PORT", 8002, 0)),
        )


# ------------------------------------------------------------------ the service


class StateCache:
    def __init__(
        self,
        *,
        source: MessageSource,
        store: StateStore,
        metrics: StateMetrics,
        health: HealthState,
        clock: Clock,
        ttl_s: float = 360.0,
        cleanup_interval_s: float = 30.0,
        batch_size: int = 500,
        batch_wait_s: float = 0.2,
    ) -> None:
        self._source = source
        self._store = store
        self._metrics = metrics
        self._health = health
        self._clock = clock
        self._ttl_s = ttl_s
        self._cleanup_interval_s = cleanup_interval_s
        self._batch_size = batch_size
        self._batch_wait_s = batch_wait_s
        self._stop = asyncio.Event()
        self._retrier = Retrier(clock, self._stop, (StateStoreUnavailable,), metrics.store_error)

    def request_stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        cleanup = asyncio.create_task(self._cleanup_loop())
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
            cleanup.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await cleanup
            await self._source.close()
            await self._store.close()

    async def _process(self, messages: list[Message]) -> None:
        if messages:
            started = self._clock.monotonic()
            now = self._clock.utcnow()
            events: list[PositionEvent] = []
            for message in messages:
                try:
                    events.append(decode(message.value))
                except InvalidMessage as bad:
                    self._metrics.invalid(bad.reason, 1)
            # Anything older than the hash expiry would only bring a vanished aircraft back.
            fresh = [e for e in events if (now - e.t_position).total_seconds() <= self._ttl_s]
            self._metrics.ignored_too_old(len(events) - len(fresh))
            if fresh:
                result = await self._retrier.run(lambda: self._store.apply(fresh))
                self._metrics.applied(result.applied)
                self._metrics.ignored_older(result.ignored)
            self._metrics.batch_seconds(self._clock.monotonic() - started)
            try:
                await self._source.commit()
            except CommitFailed as error:
                # Re-applying these events later changes nothing, so this is safe to ignore.
                log.warning("could not commit offsets (%s); continuing", error)
            try:
                for partition, records in (await self._source.lag()).items():
                    self._metrics.consumer_lag(partition, records)
            except Exception:  # lag is a nice-to-have; never let it stop the service
                log.exception("could not read consumer lag")
        self._health.poll_succeeded(self._clock.monotonic())
        self._metrics.poll_succeeded(self._clock.utcnow().timestamp())

    async def _cleanup_loop(self) -> None:
        while True:
            await self._clock.sleep(self._cleanup_interval_s)
            await asyncio.sleep(0)
            cutoff_ms = int((self._clock.utcnow().timestamp() - self._ttl_s) * 1000)
            try:
                removed = await self._store.cleanup(cutoff_ms)
                self._metrics.removed(removed)
                self._metrics.tracked(await self._store.tracked())
            except StateStoreUnavailable as error:
                self._metrics.store_error()
                log.warning("cleanup skipped, will try again next round: %s", error)


# ------------------------------------------------------------------ the service process


async def main_async(env: Mapping[str, str]) -> None:
    from prometheus_client import CollectorRegistry

    from skystream_ingest.kafka_io import AiokafkaSource
    from skystream_ingest.metrics import PrometheusStateMetrics
    from skystream_ingest.observability import ObservabilityServer
    from skystream_ingest.redis_store import RedisStateStore

    settings = StateCacheSettings.from_env(env)
    clock = SystemClock()
    metrics = PrometheusStateMetrics(CollectorRegistry())
    health = HealthState(started_at=clock.monotonic(), max_age_s=120.0)
    cache = StateCache(
        source=AiokafkaSource(
            settings.bootstrap_servers, settings.topic, settings.group_id, start_from="latest"
        ),
        store=RedisStateStore(
            host=settings.redis_host, port=settings.redis_port, ttl_s=int(settings.ttl_s)
        ),
        metrics=metrics,
        health=health,
        clock=clock,
        ttl_s=settings.ttl_s,
        cleanup_interval_s=settings.cleanup_interval_s,
        batch_size=settings.batch_size,
        batch_wait_s=settings.batch_wait_s,
    )
    server = ObservabilityServer(
        metrics.render, health, clock.monotonic, settings.metrics_host, settings.metrics_port
    )
    await server.start()
    remove_handlers = install_signal_handlers(cache)
    log.info(
        "state-cache started: kafka=%s topic=%s group=%s redis=%s:%d metrics=%s:%d",
        settings.bootstrap_servers,
        settings.topic,
        settings.group_id,
        settings.redis_host,
        settings.redis_port,
        settings.metrics_host,
        server.port,
    )
    try:
        await cache.run()
    finally:
        remove_handlers()
        await server.stop()
        log.info("state-cache stopped")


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
    from skystream_ingest import state_cache

    sys.exit(state_cache.main())
