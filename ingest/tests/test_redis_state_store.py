"""The two Lua scripts and the Redis store, against a real Redis. Skipped unless REDIS_HOST is set.

Locally, with the compose stack up (`make up`):
    REDIS_HOST=localhost pytest tests/test_redis_state_store.py
Every test uses its own key namespace (itest:<random>:) and removes only its own keys, so the
live aircraft state is never touched.
"""

import os
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
import redis.asyncio as redis

from skystream_ingest.events import PositionEvent
from skystream_ingest.redis_store import RedisStateStore
from skystream_ingest.state_cache import StateStoreUnavailable

REDIS_HOST = os.environ.get("REDIS_HOST")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not REDIS_HOST, reason="REDIS_HOST is not set"),
]

NOW = datetime.now(UTC).replace(microsecond=0)


def report(
    icao: str = "a1b2c3",
    seconds_ago: float = 0.0,
    lat: float = 30.0,
    lon: float = -97.0,
    **fields: object,
) -> PositionEvent:
    t = NOW - timedelta(seconds=seconds_ago)
    base: dict[str, object] = {
        "icao24": icao,
        "source": "opensky",
        "lat": lat,
        "lon": lon,
        "on_ground": False,
        "t_position": t,
        "t_received": t + timedelta(seconds=1),
    }
    return PositionEvent(**{**base, **fields})  # type: ignore[arg-type]


def ms(seconds_ago: float) -> int:
    return int((NOW - timedelta(seconds=seconds_ago)).timestamp() * 1000)


class Env:
    def __init__(self, namespace: str, store: RedisStateStore, client: redis.Redis) -> None:
        self.ns = namespace
        self.store = store
        self.client = client

    async def hash(self, icao: str) -> dict[str, str]:
        raw = await self.client.hgetall(f"{self.ns}aircraft:{icao}")
        return {str(k): str(v) for k, v in raw.items()}

    async def seen(self) -> dict[str, float]:
        pairs = await self.client.zrange(f"{self.ns}aircraft:seen", 0, -1, withscores=True)
        return {str(pair[0]): float(pair[1]) for pair in pairs}

    async def geo_members(self) -> list[str]:
        members = await self.client.zrange(f"{self.ns}aircraft:geo", 0, -1)
        return [str(member) for member in members]

    async def position(self, icao: str) -> tuple[float, float]:
        """(lon, lat) as stored in the GEO set."""
        found = await self.client.geopos(f"{self.ns}aircraft:geo", icao)
        assert found and found[0] is not None, f"{icao} is not in the GEO set"
        point = list(found[0])
        return float(point[0]), float(point[1])


@pytest.fixture
async def env() -> AsyncIterator[Env]:
    assert REDIS_HOST is not None
    namespace = f"itest:{uuid.uuid4().hex[:8]}:"
    store = RedisStateStore(host=REDIS_HOST, port=REDIS_PORT, ttl_s=360, namespace=namespace)
    client: redis.Redis = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    try:
        yield Env(namespace, store, client)
    finally:
        keys = [key async for key in client.scan_iter(match=f"{namespace}*")]
        if keys:
            await client.delete(*keys)  # only this test's own keys
        await store.close()
        await client.aclose()


async def test_a_new_report_becomes_the_live_state(env: Env) -> None:
    event = report(callsign="UAL123", alt_baro_ft=3200, gs_kt=168.3, lat=30.5, lon=-97.25)
    result = await env.store.apply([event])
    assert (result.applied, result.ignored) == (1, 0)

    fields = await env.hash("a1b2c3")
    assert fields["callsign"] == "UAL123"
    assert fields["alt_baro_ft"] == "3200"
    assert fields["lat"] == "30.5"
    assert fields["t_position_ms"] == str(ms(0))
    ttl = await env.client.ttl(f"{env.ns}aircraft:a1b2c3")
    assert 355 <= ttl <= 360  # the 6-minute expiry
    assert (await env.seen()) == {"a1b2c3": float(ms(0))}
    assert await env.geo_members() == ["a1b2c3"]
    lon, lat = await env.position("a1b2c3")
    assert (round(lon, 3), round(lat, 3)) == (-97.25, 30.5)


async def test_an_older_report_never_overwrites_newer_state(env: Env) -> None:
    newer = report(seconds_ago=10, callsign="NEW1", lat=31.0)
    older = report(seconds_ago=60, callsign="OLD1", lat=29.0)
    assert (await env.store.apply([newer])).applied == 1
    result = await env.store.apply([older])  # arrives late, out of order
    assert (result.applied, result.ignored) == (0, 1)

    fields = await env.hash("a1b2c3")
    assert fields["callsign"] == "NEW1"
    assert fields["lat"] == "31.0"
    _, lat = await env.position("a1b2c3")
    assert round(lat, 3) == 31.0
    assert (await env.seen()) == {"a1b2c3": float(ms(10))}


async def test_a_duplicate_with_the_same_time_changes_nothing(env: Env) -> None:
    await env.store.apply([report(seconds_ago=5, callsign="AAA1")])
    result = await env.store.apply([report(seconds_ago=5, callsign="BBB2")])
    assert (result.applied, result.ignored) == (0, 1)
    assert (await env.hash("a1b2c3"))["callsign"] == "AAA1"


async def test_order_inside_one_batch_does_not_matter(env: Env) -> None:
    batch = [report(seconds_ago=5, callsign="NEW1"), report(seconds_ago=50, callsign="OLD1")]
    result = await env.store.apply(batch)
    assert (result.applied, result.ignored) == (1, 1)
    assert (await env.hash("a1b2c3"))["callsign"] == "NEW1"


async def test_a_batch_counts_applied_and_ignored_per_report(env: Env) -> None:
    await env.store.apply([report("aaaaaa", seconds_ago=10)])
    batch = [
        report("aaaaaa", seconds_ago=20),  # older than stored: ignored
        report("bbbbbb", seconds_ago=20),  # new aircraft
        report("cccccc", seconds_ago=20),  # new aircraft
        report("aaaaaa", seconds_ago=1),  # newer: applied
    ]
    result = await env.store.apply(batch)
    assert (result.applied, result.ignored) == (3, 1)
    assert sorted(await env.geo_members()) == ["aaaaaa", "bbbbbb", "cccccc"]


async def test_the_hash_is_replaced_so_missing_fields_disappear(env: Env) -> None:
    await env.store.apply([report(seconds_ago=20, alt_baro_ft=3000, squawk="4271")])
    await env.store.apply([report(seconds_ago=10, on_ground=True)])
    fields = await env.hash("a1b2c3")
    assert "alt_baro_ft" not in fields and "squawk" not in fields
    assert fields["on_ground"] == "1"


async def test_the_callsign_is_kept_when_a_newer_report_has_none(env: Env) -> None:
    await env.store.apply([report(seconds_ago=20, callsign="UAL123")])
    await env.store.apply([report(seconds_ago=10)])
    assert (await env.hash("a1b2c3"))["callsign"] == "UAL123"
    await env.store.apply([report(seconds_ago=5, callsign="UAL999")])
    assert (await env.hash("a1b2c3"))["callsign"] == "UAL999"


async def test_cleanup_removes_exactly_the_aircraft_not_seen_for_six_minutes(env: Env) -> None:
    await env.store.apply(
        [
            report("aaaaaa", seconds_ago=7 * 60),  # stale
            report("bbbbbb", seconds_ago=5 * 60),  # still fine
            report("cccccc", seconds_ago=10),  # fresh
            report("dddddd", seconds_ago=10 * 60),  # stale
        ]
    )
    removed = await env.store.cleanup(cutoff_ms=ms(6 * 60))
    assert removed == 2
    assert sorted(await env.geo_members()) == ["bbbbbb", "cccccc"]
    assert sorted(await env.seen()) == ["bbbbbb", "cccccc"]  # both sets agree
    assert await env.store.tracked() == 2


async def test_an_aircraft_updated_before_cleanup_is_not_removed(env: Env) -> None:
    await env.store.apply([report("aaaaaa", seconds_ago=7 * 60)])
    await env.store.apply([report("aaaaaa", seconds_ago=1)])  # reported again just now
    assert await env.store.cleanup(cutoff_ms=ms(6 * 60)) == 0
    assert await env.geo_members() == ["aaaaaa"]


async def test_cleanup_with_nothing_stale_removes_nothing(env: Env) -> None:
    assert await env.store.cleanup(cutoff_ms=ms(6 * 60)) == 0


async def test_a_box_search_returns_the_aircraft_inside_it(env: Env) -> None:
    await env.store.apply(
        [
            report("aaaaaa", seconds_ago=5, lat=30.2, lon=-97.7),  # near Austin
            report("bbbbbb", seconds_ago=5, lat=32.9, lon=-97.0),  # near Dallas
            report("cccccc", seconds_ago=5, lat=51.5, lon=-0.5),  # near London
        ]
    )
    texas = await env.client.geosearch(
        f"{env.ns}aircraft:geo", longitude=-97.5, latitude=31.5, width=500, height=500, unit="km"
    )
    assert sorted(str(member) for member in texas) == ["aaaaaa", "bbbbbb"]


async def test_scripts_are_loaded_again_after_redis_forgets_them(env: Env) -> None:
    await env.store.apply([report(seconds_ago=20)])
    await env.client.script_flush()  # what a Redis restart does to cached scripts
    result = await env.store.apply([report(seconds_ago=10)])
    assert result.applied == 1
    assert await env.store.cleanup(cutoff_ms=0) == 0


async def test_an_unreachable_redis_is_reported_as_unavailable() -> None:
    store = RedisStateStore(host="127.0.0.1", port=1, namespace="itest:down:")
    try:
        with pytest.raises(StateStoreUnavailable):
            await store.apply([report()])
        with pytest.raises(StateStoreUnavailable):
            await store.cleanup(cutoff_ms=0)
    finally:
        await store.close()


async def test_time_in_this_file_is_sane() -> None:
    assert abs(NOW.timestamp() - time.time()) < 3600
