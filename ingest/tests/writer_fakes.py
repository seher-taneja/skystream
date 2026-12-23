"""Test doubles for the db-writer: a scripted Kafka consumer, database and dead-letter queue."""

import asyncio
import json
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field

from skystream_ingest.db_rows import Row
from skystream_ingest.db_writer import (
    CommitFailed,
    DeadLettersUnavailable,
    Message,
    StoreRejected,
    StoreUnavailable,
)
from tests.fakes import make_event


def message(icao: str = "a1b2c3", t: float = 0.0, offset: int = 0, partition: int = 0) -> Message:
    value = json.dumps(make_event(icao, t=t).to_dict()).encode()
    return Message("positions.v1", partition, offset, icao.encode(), value)


def raw_message(value: bytes, offset: int = 0) -> Message:
    return Message("positions.v1", 0, offset, b"k", value)


class Log:
    """One shared, ordered record of what happened, so tests can assert on the order."""

    def __init__(self) -> None:
        self.events: list[str] = []

    def add(self, text: str) -> None:
        self.events.append(text)


class FakeMessageSource:
    """Hands out the scripted batches one by one, then blocks like an idle topic."""

    def __init__(self, batches: list[list[Message]], log: Log) -> None:
        self._batches = list(batches)
        self._log = log
        self.commits = 0
        self.closed = False
        self.fail_commits = 0
        self.lag_by_partition: dict[int, int] = {0: 0}

    async def next_batch(self, max_records: int, max_wait_s: float) -> list[Message]:
        if self._batches:
            return self._batches.pop(0)
        await asyncio.Event().wait()
        return []

    async def commit(self) -> None:
        if self.fail_commits:
            self.fail_commits -= 1
            raise CommitFailed("group rebalanced")
        self.commits += 1
        self._log.add("commit")

    async def lag(self) -> dict[int, int]:
        return dict(self.lag_by_partition)

    async def close(self) -> None:
        self.closed = True


class FakeStore:
    """Keeps rows by (icao24, t_position) like the real unique key."""

    def __init__(self, log: Log) -> None:
        self._log = log
        self.rows: dict[tuple[str, object], Row] = {}
        self.unavailable_times = 0  # next N inserts raise StoreUnavailable
        self.reject_icao: set[str] = set()  # a batch containing these raises StoreRejected
        self.calls: list[int] = []
        self.closed = False

    async def insert(self, rows: Sequence[Row]) -> int:
        self.calls.append(len(rows))
        if self.unavailable_times:
            self.unavailable_times -= 1
            raise StoreUnavailable("connection refused")
        if any(row[1] in self.reject_icao for row in rows):
            raise StoreRejected("invalid input")
        inserted = 0
        for row in rows:
            key = (row[1], row[0])
            if key not in self.rows:
                self.rows[key] = row
                inserted += 1
        self._log.add(f"insert:{len(rows)}")
        return inserted

    async def close(self) -> None:
        self.closed = True


@dataclass
class FakeDeadLetters:
    log: Log
    sent: list[tuple[Message, str]] = field(default_factory=list)
    unavailable_times: int = 0
    closed: bool = False

    async def send(self, message: Message, reason: str) -> None:
        if self.unavailable_times:
            self.unavailable_times -= 1
            raise DeadLettersUnavailable("kafka down")
        self.sent.append((message, reason))
        self.log.add(f"dlq:{reason}")

    async def close(self) -> None:
        self.closed = True


@dataclass
class FakeWriterMetrics:
    batches: list[tuple[int, int, int]] = field(default_factory=list)  # size, inserted, dupes
    dead_lettered_by_reason: Counter[str] = field(default_factory=Counter)
    lag: dict[int, int] = field(default_factory=dict)
    store_errors: int = 0
    polls: int = 0

    def batch_done(self, size: int, seconds: float, inserted: int, duplicates: int) -> None:
        self.batches.append((size, inserted, duplicates))

    def dead_lettered(self, reason: str, count: int) -> None:
        self.dead_lettered_by_reason[reason] += count

    def consumer_lag(self, partition: int, records: int) -> None:
        self.lag[partition] = records

    def store_error(self) -> None:
        self.store_errors += 1

    def poll_succeeded(self, unix_seconds: float) -> None:
        self.polls += 1
