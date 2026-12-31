import gzip
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from skystream_ingest.events import PositionEvent
from skystream_ingest.replay import ReplaySource
from skystream_ingest.sources import Batch
from tests.fakes import BASE_TIME, FakeClock, make_event

pytestmark = pytest.mark.anyio

NOW = datetime(2027, 1, 1, 12, 0, 0, tzinfo=UTC)


def write(path: Path, events: list[PositionEvent]) -> Path:
    with gzip.open(path, "wt") as f:
        for event in events:
            f.write(json.dumps(event.to_dict()) + "\n")
    return path


async def collect(source: ReplaySource) -> list[tuple[Batch, float, datetime]]:
    """Every batch with the fake time at which it was handed out."""
    out: list[tuple[Batch, float, datetime]] = []
    async for batch in source.batches():
        out.append((batch, source.clock.monotonic(), source.clock.utcnow()))
    return out


def poll(t: float, *icaos: str) -> list[PositionEvent]:
    """One recorded poll: all events share t_received = BASE_TIME + t."""
    return [make_event(i, t=t - 2, received_after=2.0) for i in icaos]


async def test_events_with_the_same_arrival_time_come_out_as_one_batch(tmp_path: Path) -> None:
    path = write(tmp_path / "a.jsonl.gz", poll(10, "aaaaaa", "bbbbbb") + poll(70, "aaaaaa"))
    out = await collect(ReplaySource([path], speed=1.0, clock=FakeClock(NOW)))
    assert [len(b.events) for b, _, _ in out] == [2, 1]
    assert {b.source for b, _, _ in out} == {"replay"}
    assert {b.tier for b, _, _ in out} == {"file"}


async def test_original_gaps_are_kept_and_divided_by_the_speed(tmp_path: Path) -> None:
    events = poll(0, "aaaaaa") + poll(10, "aaaaaa") + poll(40, "aaaaaa")
    path = write(tmp_path / "a.jsonl.gz", events)
    out = await collect(ReplaySource([path], speed=5.0, clock=FakeClock(NOW)))
    assert [round(at, 6) for _, at, _ in out] == [0.0, 2.0, 8.0]  # gaps 10 s and 30 s, over 5


async def test_speed_one_keeps_real_time_gaps(tmp_path: Path) -> None:
    path = write(tmp_path / "a.jsonl.gz", poll(0, "aaaaaa") + poll(60, "aaaaaa"))
    out = await collect(ReplaySource([path], speed=1.0, clock=FakeClock(NOW)))
    assert [at for _, at, _ in out] == [0.0, 60.0]


async def test_timestamps_are_fresh_and_the_report_age_is_kept(tmp_path: Path) -> None:
    path = write(tmp_path / "a.jsonl.gz", poll(0, "aaaaaa") + poll(10, "aaaaaa"))
    out = await collect(ReplaySource([path], speed=2.0, clock=FakeClock(NOW)))
    for batch, _, now in out:
        event = batch.events[0]
        assert event.t_received == now
        assert (event.t_received - event.t_position).total_seconds() == 2.0  # recorded age
        assert event.source == "replay"
    assert out[0][2] == NOW


async def test_files_are_replayed_in_name_order_and_the_source_ends_after_the_last(
    tmp_path: Path,
) -> None:
    later = write(tmp_path / "positions-02.jsonl.gz", poll(100, "bbbbbb"))
    earlier = write(tmp_path / "positions-01.jsonl.gz", poll(0, "aaaaaa"))
    out = await collect(ReplaySource([later, earlier], speed=1.0, clock=FakeClock(NOW)))
    assert [b.events[0].icao24 for b, _, _ in out] == ["aaaaaa", "bbbbbb"]


async def test_the_original_data_is_not_modified_apart_from_time_and_source(
    tmp_path: Path,
) -> None:
    original = make_event("aaaaaa", t=0, lat=31.5, lon=-98.25)
    path = write(tmp_path / "a.jsonl.gz", [original])
    out = await collect(ReplaySource([path], speed=1.0, clock=FakeClock(NOW)))
    event = out[0][0].events[0]
    assert (event.icao24, event.lat, event.lon) == ("aaaaaa", 31.5, -98.25)
    assert original.t_position == BASE_TIME  # the recorded event itself is untouched


@pytest.mark.parametrize("speed", [0.0, -1.0])
def test_speed_must_be_positive(speed: float) -> None:
    with pytest.raises(ValueError, match="speed"):
        ReplaySource([], speed=speed, clock=FakeClock(NOW))


def test_the_command_line_rejects_a_bad_speed_and_missing_files(tmp_path: Path) -> None:
    from skystream_ingest.replay import main

    existing = write(tmp_path / "a.jsonl.gz", poll(0, "aaaaaa"))
    with pytest.raises(SystemExit) as bad_speed:
        main([str(existing), "--speed", "0"])
    assert bad_speed.value.code == 2
    with pytest.raises(SystemExit) as missing:
        main([str(tmp_path / "nope.jsonl.gz")])
    assert missing.value.code == 2


class SlowClock(FakeClock):
    """Every look at the wall clock costs time, like a slow reader or a busy Kafka."""

    def __init__(self, now: datetime, cost_s: float) -> None:
        super().__init__(now)
        self.cost_s = cost_s

    def utcnow(self) -> datetime:
        self.advance(self.cost_s)
        return super().utcnow()


async def test_time_spent_working_does_not_slow_the_replay_down(tmp_path: Path) -> None:
    path = write(tmp_path / "a.jsonl.gz", [e for t in (0, 10, 20) for e in poll(t, "aaaaaa")])
    source = ReplaySource([path], speed=1.0, clock=SlowClock(NOW, cost_s=3.0))
    left = [source.clock.monotonic() async for _ in source.batches()]
    assert left == [3.0, 13.0, 23.0]  # 10 s apart, not 13
    assert source.max_late_s == 0.0


async def test_a_replay_that_cannot_keep_up_says_how_late_it_was(tmp_path: Path) -> None:
    path = write(tmp_path / "a.jsonl.gz", [e for t in (0, 10, 20) for e in poll(t, "aaaaaa")])
    source = ReplaySource([path], speed=10.0, clock=SlowClock(NOW, cost_s=3.0))
    async for _ in source.batches():
        pass
    assert source.max_late_s == pytest.approx(4.0)  # due at 1 and 2 s, ready at 3 and 6 s


async def test_a_duration_ends_the_replay_in_real_seconds(tmp_path: Path) -> None:
    path = write(tmp_path / "a.jsonl.gz", [e for t in (0, 10, 20, 30) for e in poll(t, "aaaaaa")])
    source = ReplaySource([path], speed=10.0, clock=FakeClock(NOW), duration_s=2.0)
    assert len(await collect(source)) == 3
