"""Turns events into Kafka records and keeps them safe while Kafka is unreachable.

Design rule: a short Kafka outage must not lose data, and a long one must not exhaust memory.
So undelivered records wait in a bounded buffer (at most 120 s old, at most 30,000 records);
beyond that the oldest are dropped and counted.
"""

import json
from collections import Counter, deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Protocol

from skystream_ingest.clock import Clock
from skystream_ingest.events import PositionEvent

MAX_AGE_S = 120.0
MAX_RECORDS = 30_000


@dataclass(frozen=True)
class Record:
    key: bytes
    value: bytes
    queued_at: float  # monotonic seconds when the record entered the buffer


class EventSink(Protocol):
    """Anything that can deliver records; the real one is Kafka (kafka_sink.py)."""

    async def send_batch(self, records: Sequence[Record]) -> list[Record]:
        """Try to deliver all records; return the ones that were NOT delivered."""
        ...

    async def stop(self) -> None: ...


def serialize(event: PositionEvent, queued_at: float) -> Record:
    """Key = icao24 (same aircraft, same partition, in order); value = compact JSON."""
    value = json.dumps(event.to_dict(), separators=(",", ":"), ensure_ascii=True)
    return Record(event.icao24.encode("ascii"), value.encode("ascii"), queued_at)


@dataclass
class PublishResult:
    delivered: int = 0
    failed: int = 0  # records that failed to send this round (they stay buffered)
    buffered: int = 0  # records waiting after this round
    dropped: Counter[str] = field(default_factory=Counter)


class BufferedPublisher:
    def __init__(
        self,
        sink: EventSink,
        clock: Clock,
        max_age_s: float = MAX_AGE_S,
        max_records: int = MAX_RECORDS,
    ) -> None:
        self._sink = sink
        self._clock = clock
        self._max_age_s = max_age_s
        self._max_records = max_records
        self._buffer: deque[Record] = deque()

    @property
    def buffered(self) -> int:
        return len(self._buffer)

    async def publish(self, events: Sequence[PositionEvent]) -> PublishResult:
        result = PublishResult()
        now = self._clock.monotonic()
        self._buffer.extend(serialize(event, now) for event in events)
        self._expire(now, result)
        await self._flush(result)
        result.buffered = len(self._buffer)
        return result

    def _expire(self, now: float, result: PublishResult) -> None:
        while self._buffer and now - self._buffer[0].queued_at > self._max_age_s:
            self._buffer.popleft()
            result.dropped["kafka_buffer_expired"] += 1
        while len(self._buffer) > self._max_records:
            self._buffer.popleft()
            result.dropped["kafka_buffer_full"] += 1

    async def _flush(self, result: PublishResult) -> None:
        if not self._buffer:
            return
        batch = list(self._buffer)
        undelivered = await self._sink.send_batch(batch)
        result.delivered = len(batch) - len(undelivered)
        result.failed = len(undelivered)
        self._buffer = deque(undelivered)

    async def close(self) -> int:
        """Last flush attempt, then stop the sink. Returns how many records were lost."""
        result = PublishResult()
        try:
            await self._flush(result)
        finally:
            await self._sink.stop()
        return len(self._buffer)
