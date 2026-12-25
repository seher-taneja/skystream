import asyncio
import json
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta

import pytest

from skystream_ingest.alert_writer import AlertWriter, AlertWriterSettings, decode_alert
from skystream_ingest.alerts import Alert, make_alert_id
from skystream_ingest.config import ConfigError
from skystream_ingest.db_rows import InvalidMessage
from skystream_ingest.db_writer import Message
from skystream_ingest.observability import HealthState
from tests.detect_fakes import (
    FakeAlertStore,
    FakeAlertWriterMetrics,
    alert_message,
)
from tests.fakes import FakeClock, wait_until
from tests.synthetic import T0
from tests.writer_fakes import FakeDeadLetters, FakeMessageSource, Log, raw_message

pytestmark = pytest.mark.anyio


def make_alert(
    status: str = "open", seconds: int = 0, icao24: str = "a1b2c3", **fields: object
) -> Alert:
    base = Alert(
        alert_id=make_alert_id("emergency_squawk", icao24, T0),
        kind="emergency_squawk",
        severity="high",
        status="open",
        icao24=icao24,
        callsign="TST123",
        t_start=T0,
        t_updated=T0 + timedelta(seconds=seconds),
        t_closed=None,
        lat=30.5,
        lon=-97.5,
        reason="Transponder squawk 7700 (general emergency) in 2 consecutive reports.",
    )
    closed_at = T0 + timedelta(seconds=seconds) if status == "closed" else None
    return replace(base, status=status, t_closed=closed_at, **fields)  # type: ignore[arg-type]


class Rig:
    def __init__(self, batches: list[list[Message]]) -> None:
        self.log = Log()
        self.source = FakeMessageSource(batches, self.log)
        self.store = FakeAlertStore(self.log)
        self.dead_letters = FakeDeadLetters(self.log)
        self.metrics = FakeAlertWriterMetrics()
        self.health = HealthState(started_at=0.0, max_age_s=120.0)
        self.writer = AlertWriter(
            source=self.source,
            store=self.store,
            dead_letters=self.dead_letters,
            metrics=self.metrics,
            health=self.health,
            clock=FakeClock(),
        )

    async def run_until(self, condition: Callable[[], bool]) -> None:
        task = asyncio.create_task(self.writer.run())
        await wait_until(condition)
        self.writer.request_stop()
        await asyncio.wait_for(task, timeout=5)


# ---------------------------------------------------------------- decoding


def test_a_valid_alert_round_trips() -> None:
    alert = make_alert("closed", 90, callsign=None)
    assert decode_alert(json.dumps(alert.to_dict()).encode()) == alert


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (b"not json", "not_json"),
        (b"", "not_json"),
        (b"[1, 2]", "not_an_object"),
        (b"{}", "invalid_"),
    ],
)
def test_unusable_alert_messages_are_named(value: bytes, reason: str) -> None:
    with pytest.raises(InvalidMessage) as caught:
        decode_alert(value)
    assert caught.value.reason.startswith(reason)


def test_a_field_that_breaks_the_schema_is_named() -> None:
    data = make_alert().to_dict()
    data["severity"] = "catastrophic"
    with pytest.raises(InvalidMessage) as caught:
        decode_alert(json.dumps(data).encode())
    assert caught.value.reason == "invalid_severity"


# ---------------------------------------------------------------- the writer


async def test_alerts_are_stored_then_offsets_are_committed() -> None:
    batch = [alert_message(make_alert("open", 5), 0), alert_message(make_alert("updated", 10), 1)]
    rig = Rig([batch])
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.log.events == ["upsert:2", "commit"]
    assert rig.store.rows[make_alert().alert_id].status == "updated"
    assert rig.metrics.batches == [(2, 0)]


async def test_an_old_state_never_overwrites_a_newer_one() -> None:
    newer = make_alert("closed", 100)
    rig = Rig([[alert_message(newer, 0)], [alert_message(make_alert("updated", 50), 1)]])
    await rig.run_until(lambda: rig.source.commits >= 2)
    assert rig.store.rows[newer.alert_id].status == "closed"
    assert rig.metrics.batches == [(1, 0), (0, 1)]  # the second batch was entirely stale


async def test_at_the_same_time_closed_beats_updated_beats_open() -> None:
    batch = [
        alert_message(make_alert("closed", 40), 0),
        alert_message(make_alert("updated", 40), 1),
        alert_message(make_alert("open", 40), 2),
    ]
    rig = Rig([batch])
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.store.rows[make_alert().alert_id].status == "closed"


async def test_the_same_batch_twice_changes_nothing_the_second_time() -> None:
    batch = [alert_message(make_alert("open", 5), 0), alert_message(make_alert("updated", 9), 1)]
    rig = Rig([batch, batch])
    await rig.run_until(lambda: rig.source.commits >= 2)
    assert rig.metrics.batches == [(2, 0), (0, 2)]
    assert len(rig.store.rows) == 1


async def test_invalid_messages_go_to_the_dead_letter_topic_and_the_rest_continue() -> None:
    rig = Rig([[raw_message(b"nonsense", 0), alert_message(make_alert(), 1)]])
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert [(m.value, reason) for m, reason in rig.dead_letters.sent] == [(b"nonsense", "not_json")]
    assert len(rig.store.rows) == 1
    assert rig.metrics.dead_lettered_by_reason["not_json"] == 1


async def test_a_database_outage_is_retried_without_committing() -> None:
    rig = Rig([[alert_message(make_alert(), 0)]])
    rig.store.unavailable_times = 2
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.metrics.store_errors == 2
    assert rig.log.events == ["upsert:1", "commit"]


async def test_one_rejected_alert_is_isolated_and_dead_lettered() -> None:
    bad = make_alert(icao24="bad000")
    good = make_alert(icao24="a1b2c3")
    rig = Rig([[alert_message(bad, 0), alert_message(good, 1)]])
    rig.store.reject_ids = {bad.alert_id}
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert list(rig.store.rows) == [good.alert_id]
    assert [reason for _, reason in rig.dead_letters.sent] == ["database_rejected"]


async def test_shutdown_during_an_outage_commits_nothing() -> None:
    rig = Rig([[alert_message(make_alert(), 0)]])
    rig.store.unavailable_times = 10**6
    task = asyncio.create_task(rig.writer.run())
    await wait_until(lambda: rig.metrics.store_errors >= 1)
    rig.writer.request_stop()
    await asyncio.wait_for(task, timeout=5)
    assert rig.source.commits == 0
    assert rig.source.closed and rig.store.closed and rig.dead_letters.closed


async def test_a_failed_commit_is_tolerated() -> None:
    first = [alert_message(make_alert("open", 1), 0)]
    second = [alert_message(make_alert("updated", 2), 1)]
    rig = Rig([first, second])
    rig.source.fail_commits = 1
    await rig.run_until(lambda: rig.source.commits >= 1)
    assert rig.store.rows[make_alert().alert_id].status == "updated"


async def test_lag_and_health_are_reported() -> None:
    rig = Rig([[]])
    rig.source.lag_by_partition = {0: 4}
    await rig.run_until(lambda: rig.metrics.polls >= 1)
    assert rig.health.check(0.0).healthy


# ---------------------------------------------------------------- settings


def test_settings_need_the_database_login_and_name_what_is_missing() -> None:
    with pytest.raises(ConfigError, match="POSTGRES_PASSWORD"):
        AlertWriterSettings.from_env({"POSTGRES_USER": "u", "POSTGRES_DB": "d"})


def test_settings_defaults_and_secrets_stay_out_of_repr() -> None:
    env = {"POSTGRES_USER": "u", "POSTGRES_PASSWORD": "s3cret-value", "POSTGRES_DB": "d"}
    s = AlertWriterSettings.from_env(env)
    assert (s.topic, s.group_id, s.dlq_topic) == ("alerts.v1", "alert-writer", "positions.dlq")
    assert "s3cret-value" not in repr(s)
