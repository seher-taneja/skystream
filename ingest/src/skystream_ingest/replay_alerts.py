"""Run the detectors over recorded files, offline, and list the alerts for checking by hand.

    python -m skystream_ingest.replay_alerts data/recorded/*.jsonl.gz --csv alerts-review.csv
    python -m skystream_ingest.replay_alerts --tally alerts-review.csv

No Kafka is involved: the reports go straight into the engine in the order they were recorded,
and aircraft are forgotten by stream time, exactly as in the service. The CSV has one row per
alert (its final state) and an empty `verdict` column: fill in `good` or `false` for each row,
then run --tally to get the counts per rule.
"""

import argparse
import csv
import logging
import sys
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from skystream_ingest.airports import AirportIndex, load_airports
from skystream_ingest.alerts import Alert
from skystream_ingest.detectors import DetectorEngine
from skystream_ingest.recorded import ReadStats, read_events

log = logging.getLogger("skystream.replay_alerts")

EXPIRE_EVERY = timedelta(seconds=30)
COLUMNS = (
    "alert_id",
    "kind",
    "severity",
    "icao24",
    "callsign",
    "t_start",
    "t_end",
    "final_status",
    "lat",
    "lon",
    "reason",
    "map",
    "track",
    "verdict",
)
VERDICTS = ("good", "false", "unsure")


@dataclass
class ReplayResult:
    reports: int = 0
    aircraft: set[str] = field(default_factory=set)
    ignored: int = 0
    seconds: float = 0.0
    skipped_lines: int = 0
    alerts: dict[str, Alert] = field(default_factory=dict)  # final state of each alert


def replay(paths: Sequence[Path], engine: DetectorEngine) -> ReplayResult:
    result = ReplayResult()
    started = time.monotonic()
    stream_time: datetime | None = None
    last_expire: datetime | None = None
    for path in paths:
        stats = ReadStats()
        for event in read_events(path, stats):
            result.reports += 1
            result.aircraft.add(event.icao24)
            if stream_time is None or event.t_position > stream_time:
                stream_time = event.t_position
            for alert in engine.process(event):
                result.alerts[alert.alert_id] = alert
            if last_expire is None:
                last_expire = stream_time
            elif stream_time - last_expire >= EXPIRE_EVERY:
                last_expire = stream_time
                for alert in engine.expire(stream_time):
                    result.alerts[alert.alert_id] = alert
        result.skipped_lines += stats.skipped
    if stream_time is not None:
        for alert in engine.expire(stream_time + timedelta(hours=1)):  # close what is still open
            result.alerts[alert.alert_id] = alert
    result.ignored = engine.ignored_reports
    result.seconds = time.monotonic() - started
    return result


def write_csv(alerts: Sequence[Alert], path: Path) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(COLUMNS)
        for a in sorted(alerts, key=lambda alert: (alert.kind, alert.t_start)):
            end = a.t_closed or a.t_updated
            day = a.t_start.strftime("%Y-%m-%d")
            writer.writerow(
                [
                    a.alert_id,
                    a.kind,
                    a.severity,
                    a.icao24,
                    a.callsign or "",
                    a.t_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    a.status,
                    "" if a.lat is None else a.lat,
                    "" if a.lon is None else a.lon,
                    a.reason,
                    f"https://www.google.com/maps?q={a.lat},{a.lon}" if a.lat is not None else "",
                    f"https://globe.adsbexchange.com/?icao={a.icao24}&showTrace={day}",
                    "",
                ]
            )


def tally(path: Path) -> dict[str, Counter[str]]:
    """Counts of good / false / unsure / not yet judged, per rule, from a reviewed CSV."""
    counts: dict[str, Counter[str]] = {}
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            verdict = (row.get("verdict") or "").strip().lower()
            label = verdict if verdict in VERDICTS else "todo"
            counts.setdefault(row["kind"], Counter())[label] += 1
    return counts


def print_summary(result: ReplayResult) -> None:
    by_kind = Counter(a.kind for a in result.alerts.values())
    rate = result.reports / result.seconds if result.seconds else 0
    print(
        f"{result.reports:,} reports from {len(result.aircraft):,} aircraft in "
        f"{result.seconds:.1f} s ({rate:,.0f} reports/s); {result.ignored:,} ignored as "
        f"late or duplicate; {result.skipped_lines} unreadable lines"
    )
    print(f"{len(result.alerts)} alerts:")
    for kind in ("emergency_squawk", "rapid_descent", "go_around", "holding"):
        print(f"  {kind:17s} {by_kind.get(kind, 0)}")


def print_tally(counts: dict[str, Counter[str]]) -> None:
    for kind, c in sorted(counts.items()):
        total = sum(c.values())
        print(
            f"{kind:17s} total {total:4d}  good {c['good']:4d}  false {c['false']:4d}  "
            f"unsure {c['unsure']:4d}  not yet judged {c['todo']:4d}"
        )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("files", nargs="*", type=Path, help="recorded .jsonl.gz files")
    parser.add_argument("--csv", type=Path, help="write the alerts here for review")
    parser.add_argument("--tally", type=Path, help="count the verdicts in a reviewed CSV and exit")
    parser.add_argument("--airports", type=Path, default=Path("data/ourairports/airports.csv"))
    parser.add_argument("--runways", type=Path, default=Path("data/ourairports/runways.csv"))
    args = parser.parse_args(argv)
    logging.basicConfig(level="INFO", format="%(levelname)s %(message)s")

    if args.tally:
        print_tally(tally(args.tally))
        return 0
    if not args.files:
        parser.error("give at least one recorded file (or --tally)")
    for path in (args.airports, args.runways):
        if not path.is_file():
            print(f"{path} not found (download it from OurAirports, see docs/progress.md)")
            return 2
    airports = load_airports(args.airports, args.runways)
    log.info("loaded %d airports", len(airports))
    result = replay(sorted(args.files), DetectorEngine(AirportIndex(airports)))
    print_summary(result)
    if args.csv:
        write_csv(list(result.alerts.values()), args.csv)
        print(f"wrote {len(result.alerts)} alerts to {args.csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
