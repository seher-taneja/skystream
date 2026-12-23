import json

import pytest

from skystream_ingest.publisher import BufferedPublisher, serialize
from skystream_ingest.schema import position_violations
from tests.fakes import FakeClock, FakeSink, make_event

pytestmark = pytest.mark.anyio


def build(**options: int) -> tuple[BufferedPublisher, FakeSink, FakeClock]:
    sink = FakeSink()
    clock = FakeClock()
    return BufferedPublisher(sink, clock, **options), sink, clock


def test_a_record_is_keyed_by_icao24_and_holds_compact_schema_valid_json() -> None:
    record = serialize(make_event("a1b2c3", t=5), queued_at=0.0)
    assert record.key == b"a1b2c3"
    assert b": " not in record.value and b", " not in record.value  # compact separators
    assert position_violations(json.loads(record.value)) == []


async def test_events_are_delivered_and_counted() -> None:
    publisher, sink, _ = build()
    result = await publisher.publish([make_event("aaaaaa"), make_event("bbbbbb")])
    assert (result.delivered, result.failed, result.buffered) == (2, 0, 0)
    assert sink.delivered_keys() == ["aaaaaa", "bbbbbb"]
    assert dict(result.dropped) == {}


async def test_when_kafka_is_down_events_are_buffered_not_lost() -> None:
    publisher, sink, _ = build()
    sink.up = False
    result = await publisher.publish([make_event("aaaaaa"), make_event("bbbbbb")])
    assert (result.delivered, result.failed, result.buffered) == (0, 2, 2)
    assert sink.delivered == []


async def test_when_kafka_returns_the_buffer_is_sent_first_in_order() -> None:
    publisher, sink, _ = build()
    sink.up = False
    await publisher.publish([make_event("aaaaaa", t=1), make_event("bbbbbb", t=1)])
    sink.up = True
    result = await publisher.publish([make_event("cccccc", t=2)])
    assert sink.delivered_keys() == ["aaaaaa", "bbbbbb", "cccccc"]
    assert (result.delivered, result.buffered) == (3, 0)


async def test_only_the_records_that_failed_stay_in_the_buffer() -> None:
    publisher, sink, _ = build()
    sink.fail_keys = {b"bbbbbb"}
    result = await publisher.publish([make_event("aaaaaa"), make_event("bbbbbb")])
    assert (result.delivered, result.failed, result.buffered) == (1, 1, 1)
    sink.fail_keys = set()
    again = await publisher.publish([])
    assert again.delivered == 1
    assert sink.delivered_keys() == ["aaaaaa", "bbbbbb"]


async def test_events_older_than_two_minutes_in_the_buffer_are_dropped_and_counted() -> None:
    publisher, sink, clock = build()
    sink.up = False
    await publisher.publish([make_event("aaaaaa"), make_event("bbbbbb")])
    clock.advance(121)
    sink.up = True
    result = await publisher.publish([make_event("cccccc")])
    assert dict(result.dropped) == {"kafka_buffer_expired": 2}
    assert sink.delivered_keys() == ["cccccc"]


async def test_events_just_inside_two_minutes_survive() -> None:
    publisher, sink, clock = build()
    sink.up = False
    await publisher.publish([make_event("aaaaaa")])
    clock.advance(119)
    sink.up = True
    await publisher.publish([])
    assert sink.delivered_keys() == ["aaaaaa"]


async def test_a_full_buffer_drops_the_oldest_and_counts_them() -> None:
    publisher, sink, _ = build(max_records=5)
    sink.up = False
    events = [make_event(f"{i:06x}", t=i) for i in range(8)]
    result = await publisher.publish(events)
    assert dict(result.dropped) == {"kafka_buffer_full": 3}
    assert result.buffered == 5
    sink.up = True
    await publisher.publish([])
    assert sink.delivered_keys() == [f"{i:06x}" for i in range(3, 8)]  # the newest five


async def test_close_tries_one_last_flush_then_stops_the_sink() -> None:
    publisher, sink, _ = build()
    sink.up = False
    await publisher.publish([make_event("aaaaaa")])
    sink.up = True
    lost = await publisher.close()
    assert lost == 0
    assert sink.delivered_keys() == ["aaaaaa"]
    assert sink.stopped


async def test_close_reports_what_it_could_not_deliver() -> None:
    publisher, sink, _ = build()
    sink.up = False
    await publisher.publish([make_event("aaaaaa"), make_event("bbbbbb")])
    assert await publisher.close() == 2
    assert sink.stopped
