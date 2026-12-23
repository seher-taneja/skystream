import asyncio
import os
import signal
from collections import Counter
from pathlib import Path

import pytest

from skystream_ingest.cleaning import Cleaner
from skystream_ingest.collector import Collector, CollectorSettings, install_signal_handlers
from skystream_ingest.config import ConfigError
from skystream_ingest.observability import HealthState
from skystream_ingest.publisher import BufferedPublisher
from skystream_ingest.sources import Batch
from tests.fakes import (
    FakeClock,
    FakeMetrics,
    FakeRecorder,
    FakeSink,
    FakeSource,
    make_event,
    wait_until,
)

pytestmark = pytest.mark.anyio


def batch(
    *events_args: tuple[str, float],
    dropped: dict[str, int] | None = None,
    corrected: dict[str, int] | None = None,
) -> Batch:
    return Batch(
        source="opensky",
        tier="world",
        events=[make_event(icao, t=t) for icao, t in events_args],
        dropped=dropped or {},
        corrected=corrected or {},
        credits_remaining=3900,
    )


def build(
    source: FakeSource, recorder: FakeRecorder | None = None
) -> tuple[Collector, FakeSink, FakeMetrics, HealthState]:
    sink = FakeSink()
    clock = FakeClock()
    metrics = FakeMetrics()
    health = HealthState(started_at=0.0, max_age_s=600.0)
    collector = Collector(
        source=source,
        cleaner=Cleaner(),
        publisher=BufferedPublisher(sink, clock),
        metrics=metrics,
        health=health,
        clock=clock,
        recorder=recorder,
    )
    return collector, sink, metrics, health


async def test_a_batch_is_cleaned_published_and_measured() -> None:
    source = FakeSource([batch(("aaaaaa", 10), ("aaaaaa", 10), dropped={"no_position": 2})])
    collector, sink, metrics, health = build(source)
    task = asyncio.create_task(collector.run())
    await wait_until(lambda: len(sink.delivered) == 1)
    collector.request_stop()
    await task

    assert sink.delivered_keys() == ["aaaaaa"]
    assert metrics.published_by_source == Counter({"opensky": 1})
    assert metrics.dropped_by_reason == Counter({"no_position": 2, "stale_or_duplicate": 1})
    assert metrics.credits == 3900
    assert metrics.buffer == 0
    assert metrics.last_success_calls == 1
    assert health.check(now=1.0).seconds_since_last_poll is not None


async def test_corrected_reports_are_counted_separately_from_drops() -> None:
    source = FakeSource([batch(("aaaaaa", 10), corrected={"callsign_discarded": 3})])
    collector, sink, metrics, _ = build(source)
    task = asyncio.create_task(collector.run())
    await wait_until(lambda: len(sink.delivered) == 1)
    collector.request_stop()
    await task
    assert metrics.corrected_by_reason == Counter({"callsign_discarded": 3})
    assert metrics.dropped_by_reason == Counter()


async def test_an_error_while_handling_one_batch_is_counted_and_the_next_batch_still_runs() -> None:
    source = FakeSource([batch(("aaaaaa", 10)), batch(("bbbbbb", 10))])
    collector, sink, metrics, _ = build(source)
    sink.crash_next = RuntimeError("unexpected")
    task = asyncio.create_task(collector.run())
    await wait_until(lambda: "bbbbbb" in sink.delivered_keys())
    collector.request_stop()
    await task
    assert metrics.batch_errors_count == 1
    assert "bbbbbb" in sink.delivered_keys()


async def test_cleaned_events_are_recorded_and_the_recorder_is_closed_on_shutdown() -> None:
    recorder = FakeRecorder()
    source = FakeSource([batch(("aaaaaa", 10), ("aaaaaa", 10), ("bbbbbb", 10))])
    collector, sink, _, _ = build(source, recorder)
    task = asyncio.create_task(collector.run())
    await wait_until(lambda: len(sink.delivered) == 2)
    collector.request_stop()
    await task
    assert recorder.recorded == ["aaaaaa", "bbbbbb"]  # the duplicate was cleaned away first
    assert recorder.closed


async def test_a_recording_failure_is_counted_and_publishing_continues() -> None:
    recorder = FakeRecorder(fail=True)
    source = FakeSource([batch(("aaaaaa", 10))])
    collector, sink, metrics, _ = build(source, recorder)
    task = asyncio.create_task(collector.run())
    await wait_until(lambda: len(sink.delivered) == 1)
    collector.request_stop()
    await task
    assert metrics.recorder_errors == 1
    assert sink.delivered_keys() == ["aaaaaa"]


async def test_kafka_down_keeps_the_collector_running_and_counts_the_errors() -> None:
    source = FakeSource([batch(("aaaaaa", 10), ("bbbbbb", 10))])
    collector, sink, metrics, _ = build(source)
    sink.up = False
    task = asyncio.create_task(collector.run())
    await wait_until(lambda: metrics.kafka_errors == 2)
    assert metrics.buffer == 2
    assert not task.done()
    sink.up = True
    collector.request_stop()
    await task
    assert sink.delivered_keys() == ["aaaaaa", "bbbbbb"]  # flushed during shutdown


async def test_shutdown_stops_the_sink_and_returns() -> None:
    collector, sink, _, _ = build(FakeSource([]))
    task = asyncio.create_task(collector.run())
    await asyncio.sleep(0)
    collector.request_stop()
    await asyncio.wait_for(task, timeout=5)
    assert sink.stopped


async def test_a_crash_in_the_source_still_cleans_up_and_is_raised() -> None:
    source = FakeSource([batch(("aaaaaa", 10))], then_raise=RuntimeError("boom"))
    collector, sink, _, _ = build(source)
    with pytest.raises(RuntimeError, match="boom"):
        await collector.run()
    assert sink.stopped
    assert sink.delivered_keys() == ["aaaaaa"]


async def test_sigterm_asks_the_collector_to_stop() -> None:
    collector, sink, _, _ = build(FakeSource([]))
    remove = install_signal_handlers(collector)
    try:
        task = asyncio.create_task(collector.run())
        await asyncio.sleep(0)
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(task, timeout=5)
    finally:
        remove()
    assert sink.stopped


def test_settings_have_safe_defaults() -> None:
    settings = CollectorSettings.from_env({})
    assert settings.bootstrap_servers == "localhost:9094"
    assert settings.topic == "positions.v1"
    assert settings.metrics_host == "127.0.0.1"  # not exposed beyond this machine by default
    assert settings.metrics_port == 8000
    assert settings.record_dir is None  # recording is off unless asked for


def test_recording_is_switched_on_by_record_dir() -> None:
    settings = CollectorSettings.from_env({"RECORD_DIR": "/data/recorded"})
    assert settings.record_dir == Path("/data/recorded")


def test_settings_read_the_environment() -> None:
    settings = CollectorSettings.from_env(
        {
            "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
            "COLLECTOR_METRICS_HOST": "0.0.0.0",
            "COLLECTOR_METRICS_PORT": "9100",
        }
    )
    assert (settings.bootstrap_servers, settings.metrics_host, settings.metrics_port) == (
        "kafka:9092",
        "0.0.0.0",
        9100,
    )


def test_a_bad_port_is_a_config_error() -> None:
    with pytest.raises(ConfigError, match="COLLECTOR_METRICS_PORT"):
        CollectorSettings.from_env({"COLLECTOR_METRICS_PORT": "abc"})
