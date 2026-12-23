import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime

import pytest

from skystream_ingest.config import ConfigError
from skystream_ingest.db_writer import Message
from skystream_ingest.events import PositionEvent
from skystream_ingest.observability import HealthState
from skystream_ingest.state_cache import StateCache, StateCacheSettings, hash_fields
from tests.fakes import BASE_TIME, FakeClock, make_event, wait_until
from tests.state_fakes import FakeStateMetrics, FakeStateStore
from tests.writer_fakes import FakeMessageSource, Log, message, raw_message

pytestmark = pytest.mark.anyio

NOW = BASE_TIME.replace(minute=10)  # the fake clock starts 10 minutes after BASE_TIME


class Rig:
    def __init__(self, batches: list[list[Message]]) -> None:
        self.log = Log()
        self.source = FakeMessageSource(batches, self.log)
        self.store = FakeStateStore(self.log)
        self.metrics = FakeStateMetrics()
        self.health = HealthState(started_at=0.0, max_age_s=120.0)
        self.clock = FakeClock(NOW)
        self.cache = StateCache(
            source=self.source,
            store=self.store,
            metrics=self.metrics,
            health=self.health,
            clock=self.clock,
            ttl_s=360.0,
            cleanup_interval_s=30.0,
        )

    async def run_until(self, condition: Callable[[], bool]) -> None:
        task = asyncio.create_task(self.cache.run())
        await wait_until(condition)
        self.cache.request_stop()
        await asyncio.wait_for(task, timeout=5)


def at(seconds_ago: float, icao: str = "aaaaaa", offset: int = 0) -> Message:
    """A message whose position is `seconds_ago` before the fake clock's now."""
    t = (NOW - BASE_TIME).total_seconds() - seconds_ago
    return message(icao, t=t, offset=offset)


def event_fields(event: PositionEvent) -> dict[str, str]:
    flat = hash_fields(event)
    return dict(zip(flat[::2], flat[1::2], strict=True))


# ---------------------------------------------------------------- what is stored per aircraft


def test_the_hash_holds_the_fields_that_have_values_as_text() -> None:
    event = PositionEvent(
        icao24="a1b2c3",
        source="opensky",
        lat=30.5,
        lon=-97.25,
        on_ground=False,
        t_position=datetime(2026, 12, 14, 18, 3, 5, tzinfo=UTC),
        t_received=datetime(2026, 12, 14, 18, 3, 7, 412000, tzinfo=UTC),
        callsign="UAL123",
        alt_baro_ft=3200,
        gs_kt=168.3,
        squawk="4271",
    )
    assert event_fields(event) == {
        "icao24": "a1b2c3",
        "callsign": "UAL123",
        "source": "opensky",
        "lat": "30.5",
        "lon": "-97.25",
        "alt_baro_ft": "3200",
        "gs_kt": "168.3",
        "on_ground": "0",
        "squawk": "4271",
        "t_position": "2026-12-14T18:03:05Z",
        "t_received": "2026-12-14T18:03:07.412Z",
    }


def test_missing_values_are_left_out_so_the_old_value_is_not_kept() -> None:
    fields = event_fields(make_event())
    for name in ("callsign", "alt_baro_ft", "gs_kt", "vrate_fpm", "squawk"):
        assert name not in fields


def test_on_ground_is_stored_as_one_or_zero() -> None:
    grounded = PositionEvent(
        icao24="a1b2c3",
        source="opensky",
        lat=1.0,
        lon=2.0,
        on_ground=True,
        t_position=BASE_TIME,
        t_received=BASE_TIME,
    )
    assert event_fields(grounded)["on_ground"] == "1"


# ---------------------------------------------------------------- the service


async def test_a_batch_is_applied_and_only_then_committed() -> None:
    rig = Rig([[at(10, "aaaaaa", 0), at(10, "bbbbbb", 1)]])
    await rig.run_until(lambda: rig.source.commits == 1)
    assert rig.log.events == ["apply:2", "commit"]
    assert rig.metrics.applied_total == 2


async def test_reports_that_are_not_newer_are_counted_not_failed() -> None:
    rig = Rig([[at(30, "aaaaaa", 0)], [at(40, "aaaaaa", 1), at(5, "aaaaaa", 2)]])
    await rig.run_until(lambda: rig.source.commits == 2)
    assert rig.metrics.applied_total == 2  # the first, and the newest (5 s ago)
    assert rig.metrics.ignored_older_total == 1  # 40 s ago is older than the stored 30 s ago


async def test_events_older_than_the_expiry_are_ignored_without_touching_redis() -> None:
    rig = Rig([[at(7 * 60, "aaaaaa", 0), at(10, "bbbbbb", 1)]])
    await rig.run_until(lambda: rig.source.commits == 1)
    assert rig.store.apply_calls == [["bbbbbb"]]
    assert rig.metrics.ignored_too_old_total == 1


async def test_a_batch_of_only_old_events_still_commits() -> None:
    rig = Rig([[at(3600, "aaaaaa", 0)]])
    await rig.run_until(lambda: rig.source.commits == 1)
    assert rig.store.apply_calls == []


async def test_invalid_messages_are_counted_and_skipped_not_dead_lettered() -> None:
    rig = Rig([[raw_message(b"{not json", 0), at(10, "aaaaaa", 1)]])
    await rig.run_until(lambda: rig.source.commits == 1)
    assert rig.metrics.invalid_by_reason == {"not_json": 1}
    assert rig.metrics.applied_total == 1


async def test_nothing_is_committed_while_redis_is_down_and_the_batch_is_retried() -> None:
    rig = Rig([[at(10)]])
    rig.store.unavailable_times = 3
    await rig.run_until(lambda: rig.source.commits == 1)
    assert len(rig.store.apply_calls) == 4
    assert rig.log.events == ["apply:1", "commit"]
    assert rig.metrics.store_errors == 3
    assert sum(rig.clock.sleeps) >= 1 + 2 + 4


async def test_shutting_down_while_redis_is_down_commits_nothing() -> None:
    rig = Rig([[at(10)]])
    rig.store.unavailable_times = 10_000
    task = asyncio.create_task(rig.cache.run())
    await wait_until(lambda: rig.metrics.store_errors >= 2)
    rig.cache.request_stop()
    await asyncio.wait_for(task, timeout=5)
    assert rig.source.commits == 0
    assert rig.source.closed and rig.store.closed


async def test_a_failed_commit_is_not_fatal() -> None:
    rig = Rig([[at(10, "aaaaaa", 0)], [at(5, "bbbbbb", 1)]])
    rig.source.fail_commits = 1
    await rig.run_until(lambda: rig.source.commits == 1 and rig.metrics.applied_total == 2)


async def test_consumer_lag_is_reported() -> None:
    rig = Rig([[at(10)]])
    rig.source.lag_by_partition = {0: 4, 1: 0}
    await rig.run_until(lambda: rig.source.commits == 1 and bool(rig.metrics.lag))
    assert rig.metrics.lag == {0: 4, 1: 0}


# ---------------------------------------------------------------- the cleanup task


async def test_cleanup_runs_every_30_seconds_with_a_cutoff_6_minutes_back() -> None:
    rig = Rig([])
    rig.store.remove_on_cleanup = 3
    rig.store.tracked_count = 120
    task = asyncio.create_task(rig.cache.run())
    await wait_until(lambda: len(rig.store.cleanup_cutoffs) >= 2)
    rig.cache.request_stop()
    await asyncio.wait_for(task, timeout=5)
    first, second = rig.store.cleanup_cutoffs[:2]
    start_ms = int(NOW.timestamp() * 1000)
    assert first == start_ms + 30_000 - 360_000  # after the first 30 s sleep
    assert second - first == 30_000
    assert rig.metrics.removed_total >= 6
    assert rig.metrics.tracked_now == 120


async def test_cleanup_survives_redis_errors_and_tries_again() -> None:
    rig = Rig([])
    rig.store.cleanup_unavailable_times = 2
    task = asyncio.create_task(rig.cache.run())
    await wait_until(lambda: len(rig.store.cleanup_cutoffs) >= 1)
    rig.cache.request_stop()
    await asyncio.wait_for(task, timeout=5)
    assert rig.metrics.store_errors == 2


async def test_the_decoded_fake_message_is_valid_json() -> None:
    assert json.loads(at(10).value)["icao24"] == "aaaaaa"


# ---------------------------------------------------------------- settings


def test_settings_have_safe_defaults() -> None:
    settings = StateCacheSettings.from_env({})
    assert settings.group_id == "state-cache"
    assert settings.topic == "positions.v1"
    assert (settings.redis_host, settings.redis_port) == ("localhost", 6379)
    assert (settings.batch_size, settings.batch_wait_s) == (500, 0.2)
    assert settings.ttl_s == 360 and settings.cleanup_interval_s == 30
    assert settings.metrics_host == "127.0.0.1" and settings.metrics_port == 8002


def test_a_bad_number_is_a_config_error_naming_the_setting() -> None:
    with pytest.raises(ConfigError, match="REDIS_PORT"):
        StateCacheSettings.from_env({"REDIS_PORT": "x"})
    with pytest.raises(ConfigError, match="STATE_CLEANUP_INTERVAL_S"):
        StateCacheSettings.from_env({"STATE_CLEANUP_INTERVAL_S": "0"})
