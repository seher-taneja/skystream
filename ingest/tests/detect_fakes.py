"""Test doubles for the detectors service and the alert-writer."""

import json
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field

from skystream_ingest.alerts import Alert
from skystream_ingest.db_writer import Message, StoreRejected, StoreUnavailable
from skystream_ingest.detector_service import AlertSinkUnavailable
from skystream_ingest.events import PositionEvent
from tests.writer_fakes import Log

STATUS_RANK = {"open": 1, "updated": 2, "closed": 3}


def position_message(event: PositionEvent, offset: int = 0, partition: int = 0) -> Message:
    value = json.dumps(event.to_dict()).encode()
    return Message("positions.v1", partition, offset, event.icao24.encode(), value)


def alert_message(alert: Alert, offset: int = 0) -> Message:
    value = json.dumps(alert.to_dict()).encode()
    return Message("alerts.v1", 0, offset, alert.icao24.encode(), value)


class FakeAlertSink:
    def __init__(self, log: Log) -> None:
        self._log = log
        self.published: list[Alert] = []
        self.unavailable_times = 0
        self.closed = False

    async def publish(self, alerts: Sequence[Alert]) -> None:
        if self.unavailable_times:
            self.unavailable_times -= 1
            raise AlertSinkUnavailable("kafka down")
        self.published.extend(alerts)
        self._log.add(f"publish:{len(alerts)}")

    async def close(self) -> None:
        self.closed = True


@dataclass
class FakeDetectorMetrics:
    processed: int = 0
    ignored: int = 0
    invalid_by_reason: Counter[str] = field(default_factory=Counter)
    alerts_by_kind_status: Counter[tuple[str, str]] = field(default_factory=Counter)
    states: list[tuple[int, int, int]] = field(default_factory=list)
    forgotten_total: int = 0
    lag: dict[int, int] = field(default_factory=dict)
    sink_errors: int = 0
    polls: int = 0

    def reports(self, processed: int, ignored: int) -> None:
        self.processed += processed
        self.ignored += ignored

    def invalid(self, reason: str, count: int) -> None:
        self.invalid_by_reason[reason] += count

    def alerts(self, kind: str, status: str, count: int) -> None:
        self.alerts_by_kind_status[(kind, status)] += count

    def batch_seconds(self, seconds: float) -> None:
        pass

    def state(self, aircraft: int, kept_reports: int, rss_bytes: int) -> None:
        self.states.append((aircraft, kept_reports, rss_bytes))

    def forgotten(self, count: int) -> None:
        self.forgotten_total += count

    def consumer_lag(self, partition: int, records: int) -> None:
        self.lag[partition] = records

    def sink_error(self) -> None:
        self.sink_errors += 1

    def poll_succeeded(self, unix_seconds: float) -> None:
        self.polls += 1


class FakeAlertStore:
    """Applies the same rule as the SQL: newer t_updated wins, then closed > updated > open."""

    def __init__(self, log: Log) -> None:
        self._log = log
        self.rows: dict[str, Alert] = {}
        self.unavailable_times = 0
        self.reject_ids: set[str] = set()  # a call containing these raises StoreRejected
        self.calls: list[int] = []
        self.closed = False

    async def upsert(self, alerts: Sequence[Alert]) -> int:
        self.calls.append(len(alerts))
        if self.unavailable_times:
            self.unavailable_times -= 1
            raise StoreUnavailable("connection refused")
        if any(a.alert_id in self.reject_ids for a in alerts):
            raise StoreRejected("invalid input")
        changed = 0
        for alert in alerts:
            stored = self.rows.get(alert.alert_id)
            new = (alert.t_updated, STATUS_RANK[alert.status])
            if stored is None or new > (stored.t_updated, STATUS_RANK[stored.status]):
                self.rows[alert.alert_id] = alert
                changed += 1
        self._log.add(f"upsert:{len(alerts)}")
        return changed

    async def close(self) -> None:
        self.closed = True


@dataclass
class FakeAlertWriterMetrics:
    batches: list[tuple[int, int]] = field(default_factory=list)  # applied, stale
    dead_lettered_by_reason: Counter[str] = field(default_factory=Counter)
    lag: dict[int, int] = field(default_factory=dict)
    store_errors: int = 0
    polls: int = 0

    def batch_done(self, seconds: float, applied: int, stale: int) -> None:
        self.batches.append((applied, stale))

    def dead_lettered(self, reason: str, count: int) -> None:
        self.dead_lettered_by_reason[reason] += count

    def consumer_lag(self, partition: int, records: int) -> None:
        self.lag[partition] = records

    def store_error(self) -> None:
        self.store_errors += 1

    def poll_succeeded(self, unix_seconds: float) -> None:
        self.polls += 1
