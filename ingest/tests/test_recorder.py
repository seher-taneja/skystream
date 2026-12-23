import gzip
import json
from datetime import UTC, datetime
from pathlib import Path

from skystream_ingest.recorded import ReadStats, read_events
from skystream_ingest.recorder import HourlyRecorder
from skystream_ingest.schema import position_violations
from tests.fakes import FakeClock, make_event

START = datetime(2026, 12, 14, 18, 59, 0, tzinfo=UTC)


def recorder(tmp_path: Path, clock: FakeClock) -> HourlyRecorder:
    return HourlyRecorder(tmp_path / "recorded", clock)


def names(tmp_path: Path) -> list[str]:
    return sorted(p.name for p in (tmp_path / "recorded").iterdir())


def test_events_are_written_as_gzipped_json_lines_that_follow_the_schema(tmp_path: Path) -> None:
    rec = recorder(tmp_path, FakeClock(START))
    rec.record([make_event("aaaaaa", t=1), make_event("bbbbbb", t=2)])
    rec.close()
    assert names(tmp_path) == ["positions-2026-12-14T18.jsonl.gz"]
    path = tmp_path / "recorded" / "positions-2026-12-14T18.jsonl.gz"
    lines = gzip.open(path, "rt").read().splitlines()
    assert [json.loads(line)["icao24"] for line in lines] == ["aaaaaa", "bbbbbb"]
    assert all(position_violations(json.loads(line)) == [] for line in lines)


def test_the_folder_is_created_when_missing(tmp_path: Path) -> None:
    rec = recorder(tmp_path, FakeClock(START))
    rec.record([make_event()])
    rec.close()
    assert (tmp_path / "recorded").is_dir()


def test_a_new_utc_hour_starts_a_new_file(tmp_path: Path) -> None:
    clock = FakeClock(START)
    rec = recorder(tmp_path, clock)
    rec.record([make_event("aaaaaa")])
    clock.advance(120)  # 19:01
    rec.record([make_event("bbbbbb")])
    rec.close()
    assert names(tmp_path) == [
        "positions-2026-12-14T18.jsonl.gz",
        "positions-2026-12-14T19.jsonl.gz",
    ]
    first = list(read_events(tmp_path / "recorded" / "positions-2026-12-14T18.jsonl.gz"))
    assert [e.icao24 for e in first] == ["aaaaaa"]


def test_restarting_in_the_same_hour_appends_instead_of_overwriting(tmp_path: Path) -> None:
    clock = FakeClock(START)
    first = recorder(tmp_path, clock)
    first.record([make_event("aaaaaa")])
    first.close()
    second = recorder(tmp_path, clock)
    second.record([make_event("bbbbbb")])
    second.close()
    path = tmp_path / "recorded" / "positions-2026-12-14T18.jsonl.gz"
    assert [e.icao24 for e in read_events(path)] == ["aaaaaa", "bbbbbb"]


def test_data_is_readable_even_if_the_process_dies_without_closing(tmp_path: Path) -> None:
    rec = recorder(tmp_path, FakeClock(START))
    rec.record([make_event("aaaaaa"), make_event("bbbbbb")])  # never closed
    path = tmp_path / "recorded" / "positions-2026-12-14T18.jsonl.gz"
    assert [e.icao24 for e in read_events(path)] == ["aaaaaa", "bbbbbb"]


def test_a_file_cut_off_mid_write_yields_what_came_before(tmp_path: Path) -> None:
    rec = recorder(tmp_path, FakeClock(START))
    rec.record([make_event("aaaaaa")])
    rec.record([make_event("bbbbbb")])
    rec.close()
    path = tmp_path / "recorded" / "positions-2026-12-14T18.jsonl.gz"
    path.write_bytes(path.read_bytes()[:-12])  # chop the end of the file
    assert [e.icao24 for e in read_events(path)][:1] == ["aaaaaa"]


def test_bad_lines_are_skipped_and_counted(tmp_path: Path) -> None:
    good = json.dumps(make_event("aaaaaa").to_dict())
    path = tmp_path / "x.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write("not json\n" + good + '\n{"icao24": "zzz"}\n\n')
    stats = ReadStats()
    assert [e.icao24 for e in read_events(path, stats)] == ["aaaaaa"]
    assert stats.skipped == 2  # the blank line is not counted
