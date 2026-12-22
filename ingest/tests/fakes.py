"""Test doubles: a fake clock and a scripted HTTP client. No test ever touches the network."""

import json
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from skystream_ingest.http import HttpResponse, TransportError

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
