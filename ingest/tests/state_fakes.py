"""Test doubles for the state-cache service."""

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field

from skystream_ingest.events import PositionEvent
from skystream_ingest.state_cache import ApplyResult, StateStoreUnavailable
from tests.writer_fakes import Log


class FakeStateStore:
    """Mimics the Redis rule: a report is applied only if it is newer than the stored one."""

    def __init__(self, log: Log) -> None:
        self._log = log
        self.latest: dict[str, float] = {}
        self.unavailable_times = 0
        self.apply_calls: list[list[str]] = []
        self.cleanup_cutoffs: list[int] = []
        self.cleanup_unavailable_times = 0
        self.remove_on_cleanup = 0
        self.tracked_count = 0
        self.closed = False

    async def apply(self, events: Sequence[PositionEvent]) -> ApplyResult:
        self.apply_calls.append([e.icao24 for e in events])
        if self.unavailable_times:
            self.unavailable_times -= 1
            raise StateStoreUnavailable("connection refused")
        applied = 0
        for event in events:
            t = event.t_position.timestamp()
            if t > self.latest.get(event.icao24, float("-inf")):
                self.latest[event.icao24] = t
                applied += 1
        self._log.add(f"apply:{len(events)}")
        return ApplyResult(applied=applied, ignored=len(events) - applied)

    async def cleanup(self, cutoff_ms: int) -> int:
        if self.cleanup_unavailable_times:
            self.cleanup_unavailable_times -= 1
            raise StateStoreUnavailable("connection refused")
        self.cleanup_cutoffs.append(cutoff_ms)
        return self.remove_on_cleanup

    async def tracked(self) -> int:
        return self.tracked_count

    async def close(self) -> None:
        self.closed = True


@dataclass
class FakeStateMetrics:
    applied_total: int = 0
    ignored_older_total: int = 0
    ignored_too_old_total: int = 0
    invalid_by_reason: Counter[str] = field(default_factory=Counter)
    removed_total: int = 0
    tracked_now: int | None = None
    lag: dict[int, int] = field(default_factory=dict)
    store_errors: int = 0
    polls: int = 0

    def applied(self, count: int) -> None:
        self.applied_total += count

    def ignored_older(self, count: int) -> None:
        self.ignored_older_total += count

    def ignored_too_old(self, count: int) -> None:
        self.ignored_too_old_total += count

    def invalid(self, reason: str, count: int) -> None:
        self.invalid_by_reason[reason] += count

    def batch_seconds(self, seconds: float) -> None:
        pass

    def tracked(self, count: int) -> None:
        self.tracked_now = count

    def removed(self, count: int) -> None:
        self.removed_total += count

    def consumer_lag(self, partition: int, records: int) -> None:
        self.lag[partition] = records

    def store_error(self) -> None:
        self.store_errors += 1

    def poll_succeeded(self, unix_seconds: float) -> None:
        self.polls += 1
