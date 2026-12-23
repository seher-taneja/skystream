"""Small helpers for the Kafka-consuming services (state-cache; db-writer has its own copy)."""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from typing import TypeVar

from skystream_ingest.clock import Clock

T = TypeVar("T")

BACKOFF_START_S = 1.0
BACKOFF_MAX_S = 30.0
SLEEP_SLICE_S = 1.0  # sleep in slices so a shutdown request is noticed quickly


class Stopping(Exception):
    """Shutdown was requested while waiting to retry; unwind without committing anything."""


class Retrier:
    """Retries an operation on 'try again later' errors, with growing pauses, until stopped."""

    def __init__(
        self,
        clock: Clock,
        stop: asyncio.Event,
        retryable: tuple[type[Exception], ...],
        on_error: Callable[[], None],
    ) -> None:
        self._clock = clock
        self._stop = stop
        self._retryable = retryable
        self._on_error = on_error

    async def run(self, operation: Callable[[], Awaitable[T]]) -> T:
        delay = BACKOFF_START_S
        while True:
            if self._stop.is_set():
                raise Stopping
            try:
                return await operation()
            except self._retryable:
                self._on_error()
            remaining = delay
            while remaining > 0 and not self._stop.is_set():
                step = min(SLEEP_SLICE_S, remaining)
                await self._clock.sleep(step)
                await asyncio.sleep(0)  # let other tasks (and a shutdown request) run
                remaining -= step
            delay = min(delay * 2, BACKOFF_MAX_S)


async def fetch_or_stop(fetch: Awaitable[T], stop: asyncio.Event) -> T | None:
    """Await `fetch`, but give up (returning None) as soon as `stop` is set."""
    fetching = asyncio.ensure_future(fetch)
    stopper = asyncio.ensure_future(stop.wait())
    try:
        await asyncio.wait({fetching, stopper}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        stopper.cancel()
    if not fetching.done():
        fetching.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await fetching
        return None
    return fetching.result()
