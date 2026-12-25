import asyncio
from collections.abc import Callable
from datetime import timedelta

import pytest

from skystream_ingest.alerts import Alert
from skystream_ingest.config import ConfigError
from skystream_ingest.db_writer import Message
from skystream_ingest.detector_service import DetectorService, DetectorSettings
from skystream_ingest.detectors import DetectorEngine
from skystream_ingest.events import PositionEvent
from skystream_ingest.observability import HealthState
from tests.detect_fakes import FakeAlertSink, FakeDetectorMetrics, position_message
from tests.fakes import FakeClock, wait_until
from tests.synthetic import (
    T0,
    cruise_profile,
    fly,
    make_engine,
    squawk_profile,
)
from tests.writer_fakes import FakeMessageSource, Log, raw_message

pytestmark = pytest.mark.anyio


class Rig:
    def __init__(
        self,
        batches: list[list[Message]],
        engine: DetectorEngine | None = None,
        expire_interval_s: float = 30.0,
    ) -> None:
        self.log = Log()
        self.source = FakeMessageSource(batches, self.log)
        self.sink = FakeAlertSink(self.log)
        self.metrics = FakeDetectorMetrics()
        self.health = HealthState(started_at=0.0, max_age_s=120.0)
        self.clock = FakeClock(T0)
        self.engine = engine if engine is not None else make_engine()
        self.service = DetectorService(
            source=self.source,
            sink=self.sink,
            engine=self.engine,
            metrics=self.metrics,
            health=self.health,
            clock=self.clock,
            rss=lambda: 123_456,
            expire_interval_s=expire_interval_s,
        )

    async def run_until(self, condition: Callable[[], bool]) -> None:
        task = asyncio.create_task(self.service.run())
        await wait_until(condition)
        self.service.request_stop()
        await asyncio.wait_for(task, timeout=5)


def messages(events: list[PositionEvent], start: int = 0) -> list[Message]:
    return [position_message(e, offset=start + i) for i, e in enumerate(events)]


def emergency(spacing: int = 5, until_s: int | None = 420) -> list[PositionEvent]:
    return fly(squawk_profile("7700", 120, until_s), duration_s=900, spacing_s=spacing)


def kinds(alerts: list[Alert]) -> list[str]:
    return [a.status for a in alerts]


# ---------------------------------------------------------------- publish, then commit


async def test_alerts_are_published_before_offsets_are_committed() -> None:
    events = emergency(until_s=None)[:30]  # 7700 from report 24 onwards: opens at 25
    rig = Rig([messages(events)])
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.log.events.index("commit") > rig.log.events.index("publish:5")
    assert kinds(rig.sink.published) == ["open", "updated", "updated", "updated", "updated"]
    assert rig.metrics.alerts_by_kind_status[("emergency_squawk", "open")] == 1
    assert rig.metrics.alerts_by_kind_status[("emergency_squawk", "updated")] == 4


async def test_a_batch_without_alerts_is_committed_without_publishing() -> None:
    rig = Rig([messages(fly(cruise_profile(), duration_s=100, spacing_s=5))])
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.sink.published == []
    assert not any(entry.startswith("publish") for entry in rig.log.events)
    assert rig.metrics.processed == 21


async def test_unusable_messages_are_counted_and_skipped() -> None:
    good = messages(fly(cruise_profile(), duration_s=10, spacing_s=5))
    rig = Rig([[*good, raw_message(b"not json", 90), raw_message(b"{}", 91)]])
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.metrics.processed == 3
    assert sum(rig.metrics.invalid_by_reason.values()) == 2
    assert "not_json" in rig.metrics.invalid_by_reason


async def test_late_and_duplicate_reports_are_counted_as_ignored() -> None:
    events = fly(cruise_profile(), duration_s=50, spacing_s=5)
    rig = Rig([messages([*events, events[3], events[-1]])])
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.metrics.processed == len(events)
    assert rig.metrics.ignored == 2


# ---------------------------------------------------------------- Kafka trouble


async def test_a_kafka_outage_is_retried_and_nothing_is_committed_meanwhile() -> None:
    rig = Rig([messages(emergency(until_s=None)[:30])])
    rig.sink.unavailable_times = 3
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.metrics.sink_errors == 3
    assert rig.log.events.count("commit") == 1
    assert rig.log.events.index("commit") > rig.log.events.index("publish:5")


async def test_shutdown_during_an_outage_commits_nothing() -> None:
    rig = Rig([messages(emergency(until_s=None)[:30])])
    rig.sink.unavailable_times = 10**6
    task = asyncio.create_task(rig.service.run())
    await wait_until(lambda: rig.metrics.sink_errors >= 1)
    rig.service.request_stop()
    await asyncio.wait_for(task, timeout=5)
    assert rig.source.commits == 0
    assert rig.source.closed and rig.sink.closed


async def test_a_failed_commit_is_tolerated() -> None:
    rig = Rig([messages(emergency(until_s=None)[:30]), messages(emergency()[30:40], start=30)])
    rig.source.fail_commits = 1
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.sink.published  # carried on and committed the next batch


async def test_consumer_lag_is_reported() -> None:
    rig = Rig([messages(fly(cruise_profile(), duration_s=20, spacing_s=5))])
    rig.source.lag_by_partition = {0: 7, 1: 3}
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.metrics.lag == {0: 7, 1: 3}


# ---------------------------------------------------------------- forgetting aircraft


async def test_aircraft_are_forgotten_by_stream_time_not_by_the_wall_clock() -> None:
    quiet = fly(cruise_profile(), duration_s=100, spacing_s=5, icao24="aaaaaa")
    rig = Rig([messages(quiet)])
    rig.clock.advance(3600)  # the wall clock is an hour ahead: a catch-up replay looks like this
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.engine.tracked_aircraft == 1  # not forgotten, the stream has not moved on


async def test_an_aircraft_silent_for_six_minutes_of_stream_time_is_forgotten_and_closed() -> None:
    emergency_flight = emergency(until_s=None)[:60]  # last report at +295 s, alert open
    later = fly(
        cruise_profile(),
        duration_s=400,
        spacing_s=60,
        icao24="bbbbbb",
        t0=T0 + timedelta(seconds=300),
    )  # another aircraft, stream time reaches +700 s
    rig = Rig([messages(emergency_flight), messages(later, start=100)], expire_interval_s=0.0)
    await rig.run_until(lambda: rig.metrics.forgotten_total >= 1)
    closed = [a for a in rig.sink.published if a.status == "closed"]
    assert len(closed) == 1 and closed[0].icao24 == "a1b2c3"
    assert rig.engine.tracked_aircraft == 1
    aircraft, kept, rss = rig.metrics.states[-1]
    assert (aircraft, rss) == (1, 123_456)
    assert kept >= 1


async def test_the_state_size_is_reported_at_each_expiry_round() -> None:
    rig = Rig([messages(fly(cruise_profile(), duration_s=100, spacing_s=5))])
    rig.clock.advance(31)
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.metrics.states
    aircraft, kept, _ = rig.metrics.states[0]
    assert aircraft == 1 and kept == 21


# ---------------------------------------------------------------- restart


async def test_a_restart_that_replays_the_same_reports_publishes_the_same_alert_ids() -> None:
    events = emergency(5)
    first = Rig([messages(events)])
    await first.run_until(lambda: first.source.commits >= 1)
    # a new process with an empty engine; Kafka rewinds and delivers the reports again
    second = Rig([messages(events)])
    await second.run_until(lambda: second.source.commits >= 1)
    assert first.sink.published
    assert second.sink.published == first.sink.published


# ---------------------------------------------------------------- settings


def test_settings_have_sensible_defaults() -> None:
    s = DetectorSettings.from_env({})
    assert (s.positions_topic, s.alerts_topic) == ("positions.v1", "alerts.v1")
    assert s.group_id == "detectors"
    assert s.rewind_s == 900.0 and s.expire_interval_s == 30.0
    assert str(s.airports_csv) == "data/ourairports/airports.csv"


def test_settings_can_be_changed_and_bad_values_are_named() -> None:
    s = DetectorSettings.from_env({"DETECTORS_REWIND_S": "60", "DETECTORS_BATCH_SIZE": "10"})
    assert (s.rewind_s, s.batch_size) == (60.0, 10)
    with pytest.raises(ConfigError, match="DETECTORS_BATCH_SIZE"):
        DetectorSettings.from_env({"DETECTORS_BATCH_SIZE": "0"})
    with pytest.raises(ConfigError, match="DETECTORS_REWIND_S"):
        DetectorSettings.from_env({"DETECTORS_REWIND_S": "soon"})
