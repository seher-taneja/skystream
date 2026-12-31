"""Checks that nothing was lost or duplicated: compares Kafka with the database.

    python -m skystream_ingest.verify_run --airports airports.csv --runways runways.csv

Kafka's positions.v1 is the truth: it holds every report that was published. From it follow the
rows the positions table must have (one per aircraft and position time) and the alerts the
detectors must have raised (the same engine, run here once without any interruption). Meant for a
database that was empty before the run (loadtest/run.py resilience), after the consumers have
caught up. Prints one JSON line; exits with 1 if anything differs.
"""

import argparse
import asyncio
import json
import logging
import os
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from pathlib import Path

from skystream_ingest.airports import AirportIndex, load_airports
from skystream_ingest.db_rows import InvalidMessage, decode
from skystream_ingest.db_writer import WriterSettings
from skystream_ingest.detectors import DetectorEngine
from skystream_ingest.events import PositionEvent

EXPIRE_EVERY = timedelta(seconds=30)  # as the detectors service does

PositionKey = tuple[str, datetime]


@dataclass(frozen=True)
class Comparison:
    expected: int
    stored: int
    missing: int
    unexpected: int

    @property
    def ok(self) -> bool:
        return self.missing == 0 and self.unexpected == 0


def compare[K](expected: set[K], stored: Sequence[K]) -> Comparison:
    """`stored` is a list on purpose: a duplicate row must not disappear in a set."""
    unique = set(stored)
    return Comparison(
        expected=len(expected),
        stored=len(stored),
        missing=len(expected - unique),
        unexpected=len(unique - expected) + len(stored) - len(unique),
    )


def expected_alerts(events: Iterable[PositionEvent], engine: DetectorEngine) -> set[str]:
    """IDs of all alerts an uninterrupted detector raises for these reports, in this order."""
    ids: set[str] = set()
    stream_time: datetime | None = None
    last_expire: datetime | None = None
    for event in events:
        ids.update(alert.alert_id for alert in engine.process(event))
        if stream_time is None or event.t_position > stream_time:
            stream_time = event.t_position
        if last_expire is None:
            last_expire = stream_time
        elif stream_time - last_expire >= EXPIRE_EVERY:
            last_expire = stream_time
            engine.expire(stream_time)
    return ids


async def read_topic(bootstrap: str, topic: str) -> tuple[list[PositionEvent], int]:
    """Every valid report in the topic up to now, in the order it was published, and how many
    messages were not valid."""
    from aiokafka import AIOKafkaConsumer

    # Without a group the consumer gets every partition of the topic and commits nothing.
    consumer = AIOKafkaConsumer(topic, bootstrap_servers=bootstrap, enable_auto_commit=False)
    await consumer.start()
    try:
        partitions = list(consumer.assignment())
        ends = await consumer.end_offsets(partitions)
        await consumer.seek_to_beginning(*partitions)
        read: list[tuple[int, int, int, bytes]] = []
        open_partitions = {p for p in partitions if ends[p] > await consumer.position(p)}
        while open_partitions:
            for partition, messages in (await consumer.getmany(timeout_ms=1000)).items():
                for m in messages:
                    if m.offset < ends[partition] and m.value is not None:
                        read.append((m.timestamp, partition.partition, m.offset, m.value))
            open_partitions = {p for p in partitions if await consumer.position(p) < ends[p]}
    finally:
        await consumer.stop()
    read.sort(key=lambda m: m[:3])
    events: list[PositionEvent] = []
    invalid = 0
    for *_, value in read:
        try:
            events.append(decode(value))
        except InvalidMessage:
            invalid += 1
    return events, invalid


async def verify(env: Mapping[str, str], topic: str, engine: DetectorEngine) -> dict[str, object]:
    import asyncpg

    settings = WriterSettings.from_env(env)
    events, invalid = await read_topic(settings.bootstrap_servers, topic)
    connection = await asyncpg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        user=settings.postgres_user,
        password=settings.postgres_password,
        database=settings.postgres_db,
    )
    try:
        rows = await connection.fetch("SELECT icao24, t_position FROM positions")
        alert_rows = await connection.fetch("SELECT alert_id FROM alerts")
    finally:
        await connection.close()
    keys: set[PositionKey] = {(e.icao24, e.t_position) for e in events}
    positions = compare(keys, [(r["icao24"], r["t_position"]) for r in rows])
    alerts = compare(expected_alerts(events, engine), [r["alert_id"] for r in alert_rows])
    return {
        "messages": len(events),
        "invalid_messages": invalid,
        "positions": asdict(positions),
        "alerts": asdict(alerts),
        "ok": positions.ok and alerts.ok,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compare Kafka with the database.")
    parser.add_argument("--topic", default="positions.v1")
    parser.add_argument("--airports", type=Path, required=True)
    parser.add_argument("--runways", type=Path, required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level="WARNING")
    index = AirportIndex(load_airports(args.airports, args.runways))
    result = asyncio.run(verify(os.environ, args.topic, DetectorEngine(index)))
    print("VERIFY " + json.dumps(result), flush=True)
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
