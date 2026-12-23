"""The real state store, on redis-py (asyncio). Verified by tests/test_redis_state_store.py."""

import logging
from collections.abc import Sequence

import redis.asyncio as redis
from redis.exceptions import NoScriptError, RedisError

from skystream_ingest.events import PositionEvent
from skystream_ingest.redis_scripts import APPLY_POSITION, CLEANUP_STALE
from skystream_ingest.state_cache import ApplyResult, StateStoreUnavailable, hash_fields

log = logging.getLogger(__name__)

HASH_PREFIX = "aircraft:"  # aircraft:{icao24}
GEO_KEY = "aircraft:geo"
SEEN_KEY = "aircraft:seen"


class RedisStateStore:
    def __init__(self, *, host: str, port: int, ttl_s: int = 360, namespace: str = "") -> None:
        # `namespace` is empty in production; tests set it so they never touch live keys.
        self._hash_prefix = namespace + HASH_PREFIX
        self._geo_key = namespace + GEO_KEY
        self._seen_key = namespace + SEEN_KEY
        self._client = redis.Redis(
            host=host,
            port=port,
            decode_responses=True,
            socket_timeout=5.0,
            socket_connect_timeout=5.0,
        )
        self._ttl_s = ttl_s
        self._apply_sha: str | None = None
        self._cleanup_sha: str | None = None

    async def _load_scripts(self) -> None:
        self._apply_sha = await self._client.script_load(APPLY_POSITION)
        self._cleanup_sha = await self._client.script_load(CLEANUP_STALE)

    async def apply(self, events: Sequence[PositionEvent]) -> ApplyResult:
        try:
            try:
                return await self._apply(events)
            except NoScriptError:
                # Redis restarted or was flushed and forgot the scripts: load them and go again.
                await self._load_scripts()
                return await self._apply(events)
        except (RedisError, OSError) as error:
            raise StateStoreUnavailable(type(error).__name__ + ": " + str(error)) from None

    async def _apply(self, events: Sequence[PositionEvent]) -> ApplyResult:
        if self._apply_sha is None:
            await self._load_scripts()
        sha = self._apply_sha
        assert sha is not None
        pipe = self._client.pipeline(transaction=False)  # one round trip for the whole batch
        for event in events:
            pipe.evalsha(
                sha,
                3,
                self._hash_prefix + event.icao24,
                self._geo_key,
                self._seen_key,
                event.icao24,
                int(event.t_position.timestamp() * 1000),
                self._ttl_s,
                event.lon,
                event.lat,
                *hash_fields(event),
            )
        results = await pipe.execute()  # raises NoScriptError or another RedisError on failure
        applied = sum(int(r) for r in results)
        return ApplyResult(applied=applied, ignored=len(events) - applied)

    async def cleanup(self, cutoff_ms: int) -> int:
        try:
            if self._cleanup_sha is None:
                await self._load_scripts()
            try:
                removed = await self._evalsha_cleanup(cutoff_ms)
            except NoScriptError:
                await self._load_scripts()
                removed = await self._evalsha_cleanup(cutoff_ms)
            return int(removed)
        except (RedisError, OSError) as error:
            raise StateStoreUnavailable(type(error).__name__ + ": " + str(error)) from None

    async def _evalsha_cleanup(self, cutoff_ms: int) -> int:
        sha = self._cleanup_sha
        assert sha is not None
        return int(await self._client.evalsha(sha, 2, self._geo_key, self._seen_key, cutoff_ms))

    async def tracked(self) -> int:
        try:
            return int(await self._client.zcard(self._seen_key))
        except (RedisError, OSError) as error:
            raise StateStoreUnavailable(type(error).__name__ + ": " + str(error)) from None

    async def close(self) -> None:
        try:
            await self._client.aclose()
        except (RedisError, OSError) as error:
            log.warning("redis connection did not close cleanly: %s", error)
