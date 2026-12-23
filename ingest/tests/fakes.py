"""Test doubles: a fake clock and a scripted HTTP client. No test ever touches the network."""

import asyncio
import json
from collections import Counter, deque
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from skystream_ingest.events import PositionEvent, Source
from skystream_ingest.http import HttpResponse, TransportError
from skystream_ingest.publisher import Record
from skystream_ingest.sources import Batch

FIXTURES = Path(__file__).parent / "fixtures" / "opensky"


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def ok(body: Any, **headers: str) -> HttpResponse:
    return HttpResponse(200, {k.replace("_", "-"): v for k, v in headers.items()}, body)


def status(code: int, body: Any = None, **headers: str) -> HttpResponse:
    return HttpResponse(code, {k.replace("_", "-"): v for k, v in headers.items()}, body)


class FakeClock:
    """Time only moves when something sleeps, so scheduler tests run instantly."""

    def __init__(self, start_utc: datetime | None = None) -> None:
        self._mono = 0.0
        self._start = start_utc or datetime(2026, 12, 14, 0, 0, 0, tzinfo=UTC)
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self._mono

    def utcnow(self) -> datetime:
        return self._start + timedelta(seconds=self._mono)

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self._mono += max(0.0, seconds)

    def advance(self, seconds: float) -> None:
        self._mono += seconds


@dataclass(frozen=True)
class Call:
    method: str
    url: str
    params: Mapping[str, str] | None
    data: Mapping[str, str] | None
    headers: Mapping[str, str] | None


class FakeHttp:
    """Scripted responses per URL fragment. An unscripted or exhausted route fails the test."""

    def __init__(self) -> None:
        self._routes: list[tuple[str, deque[HttpResponse | Exception], bool]] = []
        self.calls: list[Call] = []

    def script(
        self,
        url_part: str,
        responses: list[HttpResponse | Exception],
        *,
        repeat_last: bool = False,
    ) -> None:
        self._routes.append((url_part, deque(responses), repeat_last))

    def calls_to(self, url_part: str) -> list[Call]:
        return [c for c in self.calls if url_part in c.url]

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        data: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> HttpResponse:
        self.calls.append(Call(method, url, params, data, headers))
        for url_part, queue, repeat_last in self._routes:
            if url_part in url:
                if not queue:
                    raise AssertionError(f"no scripted response left for {url}")
                item = queue[0] if (repeat_last and len(queue) == 1) else queue.popleft()
                if isinstance(item, Exception):
                    raise item
                return item
        raise AssertionError(f"unscripted request to {url}")


def transport_error() -> TransportError:
    return TransportError("connection failed")


BASE_TIME = datetime(2026, 12, 14, 18, 0, 0, tzinfo=UTC)
NM_PER_DEGREE_LAT = 60.0405  # one degree of latitude in nautical miles (sphere radius 3440.065)


def make_event(
    icao: str = "a1b2c3",
    t: float = 0.0,
    lat: float = 30.0,
    lon: float = -97.0,
    source: Source = "opensky",
    received_after: float = 2.0,
) -> PositionEvent:
    """A valid event `t` seconds after BASE_TIME; arrives `received_after` seconds later."""
    return PositionEvent(
        icao24=icao,
        source=source,
        lat=lat,
        lon=lon,
        on_ground=False,
        t_position=BASE_TIME + timedelta(seconds=t),
        t_received=BASE_TIME + timedelta(seconds=t + received_after),
    )


class FakeSink:
    """Stands in for Kafka. While `up` is False every record is returned as undelivered."""

    def __init__(self) -> None:
        self.up = True
        self.delivered: list[Record] = []
        self.calls = 0
        self.stopped = False
        self.fail_keys: set[bytes] = set()  # records with these keys fail even when up
        self.crash_next: Exception | None = None  # raised (once) by the next send_batch

    async def send_batch(self, records: Sequence[Record]) -> list[Record]:
        self.calls += 1
        if self.crash_next is not None:
            error, self.crash_next = self.crash_next, None
            raise error
        if not self.up:
            return list(records)
        failed = [r for r in records if r.key in self.fail_keys]
        self.delivered.extend(r for r in records if r.key not in self.fail_keys)
        return failed

    async def stop(self) -> None:
        self.stopped = True

    def delivered_keys(self) -> list[str]:
        return [r.key.decode() for r in self.delivered]


@dataclass
class FakeMetrics:
    """Records what the collector reports, so tests can assert on it."""

    published_by_source: Counter[str] = field(default_factory=Counter)
    dropped_by_reason: Counter[str] = field(default_factory=Counter)
    polls: Counter[tuple[str, str]] = field(default_factory=Counter)
    credits: int | None = None
    buffer: int | None = None
    kafka_errors: int = 0
    last_success_calls: int = 0
    corrected_by_reason: Counter[str] = field(default_factory=Counter)
    batch_errors_count: int = 0
    recorder_errors: int = 0

    def published(self, source: str, count: int) -> None:
        self.published_by_source[source] += count

    def dropped(self, reason: str, count: int) -> None:
        self.dropped_by_reason[reason] += count

    def poll(self, tier: str, outcome: str) -> None:
        self.polls[(tier, outcome)] += 1

    def credits_remaining(self, value: int) -> None:
        self.credits = value

    def buffer_size(self, value: int) -> None:
        self.buffer = value

    def kafka_send_errors(self, count: int) -> None:
        self.kafka_errors += count

    def poll_succeeded(self, unix_seconds: float) -> None:
        self.last_success_calls += 1

    def corrected(self, reason: str, count: int) -> None:
        self.corrected_by_reason[reason] += count

    def batch_error(self) -> None:
        self.batch_errors_count += 1

    def recorder_error(self) -> None:
        self.recorder_errors += 1


class FakeRecorder:
    def __init__(self, fail: bool = False) -> None:
        self.recorded: list[str] = []
        self.closed = False
        self._fail = fail

    def record(self, events: Sequence[PositionEvent]) -> None:
        if self._fail:
            raise OSError("disk full")
        self.recorded.extend(e.icao24 for e in events)

    def close(self) -> None:
        self.closed = True


class FakeSource:
    """Yields the scripted batches, then waits forever (like a live source between polls)."""

    name = "fake"

    def __init__(self, batches: list[Batch], then_raise: Exception | None = None) -> None:
        self._batches = batches
        self._then_raise = then_raise

    async def batches(self) -> AsyncIterator[Batch]:
        for batch in self._batches:
            yield batch
        if self._then_raise is not None:
            raise self._then_raise
        await asyncio.Event().wait()


async def wait_until(condition: Any, *, tries: int = 200) -> None:
    """Let the event loop run until condition() is true (never sleeps for real)."""
    for _ in range(tries):
        if condition():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition was not met")
