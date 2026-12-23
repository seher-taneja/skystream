import asyncio
from collections.abc import Callable

import pytest

from skystream_ingest.config import ConfigError
from skystream_ingest.db_writer import DbWriter, Message, WriterSettings
from skystream_ingest.observability import HealthState
from tests.fakes import FakeClock, make_event, wait_until
from tests.writer_fakes import (
    FakeDeadLetters,
    FakeMessageSource,
    FakeStore,
    FakeWriterMetrics,
    Log,
    message,
    raw_message,
)

pytestmark = pytest.mark.anyio


class Rig:
    def __init__(self, batches: list[list[Message]]) -> None:
        self.log = Log()
        self.source = FakeMessageSource(batches, self.log)
        self.store = FakeStore(self.log)
        self.dlq = FakeDeadLetters(self.log)
        self.metrics = FakeWriterMetrics()
        self.health = HealthState(started_at=0.0, max_age_s=120.0)
        self.clock = FakeClock()
        self.writer = DbWriter(
            source=self.source,
            store=self.store,
            dead_letters=self.dlq,
            metrics=self.metrics,
            health=self.health,
            clock=self.clock,
        )

    async def run_until(self, condition: Callable[[], bool]) -> None:
        task = asyncio.create_task(self.writer.run())
        await wait_until(condition)
        self.writer.request_stop()
        await asyncio.wait_for(task, timeout=5)


async def test_a_batch_is_inserted_and_only_then_committed() -> None:
    rig = Rig([[message("aaaaaa", offset=0), message("bbbbbb", offset=1)]])
    await rig.run_until(lambda: rig.source.commits == 1)
    assert rig.log.events == ["insert:2", "commit"]
    assert len(rig.store.rows) == 2
    assert rig.metrics.batches == [(2, 2, 0)]


async def test_duplicates_are_stored_once_and_counted() -> None:
    first = [message("aaaaaa", t=1, offset=0)]
    again = [message("aaaaaa", t=1, offset=1), message("bbbbbb", t=1, offset=2)]
    rig = Rig([first, again])
    await rig.run_until(lambda: rig.source.commits == 2)
    assert len(rig.store.rows) == 2
    assert rig.metrics.batches == [(1, 1, 0), (2, 1, 1)]  # second batch: 1 new, 1 duplicate


async def test_nothing_is_committed_while_the_database_is_down_and_the_batch_is_retried() -> None:
    rig = Rig([[message("aaaaaa")]])
    rig.store.unavailable_times = 3
    await rig.run_until(lambda: rig.source.commits == 1)
    assert rig.store.calls == [1, 1, 1, 1]  # three failures, then success
    assert rig.log.events == ["insert:1", "commit"]  # the commit came only after the insert
    assert rig.metrics.store_errors == 3
    assert sum(rig.clock.sleeps) >= 1 + 2 + 4  # it backed off between attempts


async def test_shutting_down_while_the_database_is_down_commits_nothing() -> None:
    rig = Rig([[message("aaaaaa")]])
    rig.store.unavailable_times = 10_000
    task = asyncio.create_task(rig.writer.run())
    await wait_until(lambda: rig.metrics.store_errors >= 2)
    rig.writer.request_stop()
    await asyncio.wait_for(task, timeout=5)
    assert rig.source.commits == 0  # Kafka will redeliver the batch to the next writer
    assert rig.source.closed and rig.store.closed and rig.dlq.closed


async def test_unusable_messages_go_to_the_dead_letter_queue_before_the_commit() -> None:
    batch = [
        message("aaaaaa", offset=0),
        raw_message(b"{not json", offset=1),
        message("bbbbbb", offset=2),
    ]
    rig = Rig([batch])
    await rig.run_until(lambda: rig.source.commits == 1)
    assert rig.log.events == ["dlq:not_json", "insert:2", "commit"]
    assert [reason for _, reason in rig.dlq.sent] == ["not_json"]
    assert rig.dlq.sent[0][0].offset == 1  # the original message, untouched
    assert len(rig.store.rows) == 2
    assert rig.metrics.dead_lettered_by_reason == {"not_json": 1}


async def test_a_batch_of_only_bad_messages_is_dead_lettered_and_committed() -> None:
    rig = Rig([[raw_message(b"x", 0), raw_message(b"[]", 1)]])
    await rig.run_until(lambda: rig.source.commits == 1)
    assert rig.store.calls == []  # no empty insert
    assert rig.metrics.dead_lettered_by_reason == {"not_json": 1, "not_an_object": 1}


async def test_a_row_the_database_rejects_is_isolated_and_the_rest_are_stored() -> None:
    batch = [message("aaaaaa", offset=0), message("bad000", offset=1), message("bbbbbb", offset=2)]
    rig = Rig([batch])
    rig.store.reject_icao = {"bad000"}
    await rig.run_until(lambda: rig.source.commits == 1)
    assert sorted(icao for icao, _ in rig.store.rows) == ["aaaaaa", "bbbbbb"]
    assert [(m.offset, r) for m, r in rig.dlq.sent] == [(1, "database_rejected")]
    assert rig.log.events[-1] == "commit"


async def test_the_commit_waits_for_the_dead_letter_queue_to_recover() -> None:
    rig = Rig([[raw_message(b"x", 0)]])
    rig.dlq.unavailable_times = 2
    await rig.run_until(lambda: rig.source.commits == 1)
    assert [reason for _, reason in rig.dlq.sent] == ["not_json"]
    assert rig.log.events == ["dlq:not_json", "commit"]


async def test_a_failed_commit_is_not_fatal_because_redelivery_is_harmless() -> None:
    rig = Rig([[message("aaaaaa", t=1, offset=0)], [message("bbbbbb", t=1, offset=1)]])
    rig.source.fail_commits = 1
    await rig.run_until(lambda: rig.source.commits == 1 and len(rig.store.rows) == 2)
    assert len(rig.store.rows) == 2


async def test_an_empty_poll_counts_as_healthy_and_does_nothing_else() -> None:
    rig = Rig([[]])
    await rig.run_until(lambda: rig.metrics.polls >= 1)
    assert rig.source.commits == 0 and rig.store.calls == []


async def test_consumer_lag_is_reported_after_each_batch() -> None:
    rig = Rig([[message("aaaaaa")]])
    rig.source.lag_by_partition = {0: 7, 1: 0}
    await rig.run_until(
        lambda: rig.source.commits == 1 and bool(rig.metrics.lag),
    )
    assert rig.metrics.lag == {0: 7, 1: 0}


async def test_the_fake_events_in_these_tests_are_valid() -> None:
    assert make_event().icao24  # guards against the helper silently changing


def test_settings_have_safe_defaults_and_need_the_database_login() -> None:
    env = {"POSTGRES_USER": "u", "POSTGRES_PASSWORD": "zq-secret-7", "POSTGRES_DB": "d"}
    settings = WriterSettings.from_env(env)
    assert settings.group_id == "db-writer"
    assert (settings.topic, settings.dlq_topic) == ("positions.v1", "positions.dlq")
    assert (settings.batch_size, settings.batch_wait_s) == (1000, 0.5)
    assert settings.metrics_host == "127.0.0.1" and settings.metrics_port == 8001
    assert settings.postgres_host == "localhost" and settings.postgres_port == 5432
    assert "zq-secret-7" not in repr(settings)  # the password never appears in logs


def test_missing_database_settings_are_named_but_never_their_values() -> None:
    with pytest.raises(ConfigError) as error:
        WriterSettings.from_env({"POSTGRES_USER": "u"})
    assert "POSTGRES_PASSWORD" in str(error.value) and "POSTGRES_DB" in str(error.value)


def test_a_bad_batch_size_is_a_config_error() -> None:
    env = {"POSTGRES_USER": "u", "POSTGRES_PASSWORD": "p", "POSTGRES_DB": "d"}
    with pytest.raises(ConfigError, match="WRITER_BATCH_SIZE"):
        WriterSettings.from_env({**env, "WRITER_BATCH_SIZE": "0"})
