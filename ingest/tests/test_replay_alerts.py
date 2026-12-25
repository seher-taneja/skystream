import csv
import gzip
import json
from pathlib import Path

from skystream_ingest.events import PositionEvent
from skystream_ingest.replay_alerts import main, replay, tally, write_csv
from tests.synthetic import (
    FAKE_AIRPORT,
    cruise_profile,
    descent_profile,
    fly,
    fly_approach,
    make_engine,
    orbit_profile,
    squawk_profile,
)


def record(path: Path, events: list[PositionEvent]) -> Path:
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event.to_dict()) + "\n")
    return path


def a_day(tmp_path: Path) -> list[Path]:
    flights = [
        fly(squawk_profile("7700", 120, 420), duration_s=900, spacing_s=5, icao24="aaaaaa"),
        fly(descent_profile(25000, -6000, 140), duration_s=300, spacing_s=5, icao24="bbbbbb"),
        fly(orbit_profile(orbit_s=360), duration_s=360, spacing_s=5, icao24="cccccc"),
        fly(cruise_profile(), duration_s=900, spacing_s=5, icao24="dddddd"),
    ]
    first = [e for flight in flights for e in flight]
    first.sort(key=lambda e: e.t_position)
    second = fly_approach("go_around", 5)
    return [
        record(tmp_path / "positions-1.jsonl.gz", first),
        record(tmp_path / "positions-2.jsonl.gz", second),
    ]


def test_the_recorded_files_produce_the_expected_alerts(tmp_path: Path) -> None:
    result = replay(a_day(tmp_path), make_engine([FAKE_AIRPORT]))
    kinds = sorted(a.kind for a in result.alerts.values())
    assert kinds == ["emergency_squawk", "go_around", "holding", "rapid_descent"]
    assert result.reports > 500
    assert len(result.aircraft) == 5
    # whatever was still open at the end of the recording is closed
    assert all(a.status == "closed" for a in result.alerts.values())


def test_an_unreadable_line_is_counted_and_skipped(tmp_path: Path) -> None:
    path = tmp_path / "positions-1.jsonl.gz"
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        handle.write("garbage\n")
        good = fly(cruise_profile(), duration_s=10, spacing_s=5)[0]
        handle.write(json.dumps(good.to_dict()) + "\n")
    result = replay([path], make_engine())
    assert (result.reports, result.skipped_lines) == (1, 1)


def test_the_review_csv_and_the_tally(tmp_path: Path) -> None:
    result = replay(a_day(tmp_path), make_engine([FAKE_AIRPORT]))
    out = tmp_path / "review.csv"
    write_csv(list(result.alerts.values()), out)
    rows = list(csv.DictReader(out.open(encoding="utf-8")))
    assert len(rows) == 4
    assert {r["verdict"] for r in rows} == {""}
    assert all(r["map"].startswith("https://www.google.com/maps?q=") for r in rows)
    assert all("showTrace=2026-12-24" in r["track"] for r in rows)

    assert tally(out)["go_around"]["todo"] == 1
    for r in rows:
        r["verdict"] = "good" if r["kind"] != "holding" else "false"
    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    counts = tally(out)
    assert counts["holding"]["false"] == 1 and counts["go_around"]["good"] == 1


def test_the_command_line_needs_the_airport_files(tmp_path: Path) -> None:
    files = a_day(tmp_path)
    assert main([str(files[0]), "--airports", str(tmp_path / "missing.csv")]) == 2
