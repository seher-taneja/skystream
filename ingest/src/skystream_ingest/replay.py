"""Replays recorded files as a source, and the command-line tool built on it.

    python -m skystream_ingest.replay --speed 5 data/recorded/positions-2026-12-14T18.jsonl.gz

The recorded gaps between polls are kept and divided by the speed. Every event gets fresh
timestamps: t_received is the moment it is published, and t_position is that moment minus the
age the report had when it was first recorded, so downstream "how old is this" logic behaves
as if the data were live. Events are published as source "replay".

Recorded data was already cleaned when it was recorded, so replay does not clean it again.
Note for later milestones: at speed above 1 the aircraft appear to move that many times faster
between reports (the gs_kt field still holds the original speed).
"""

import argparse
import asyncio
import dataclasses
import logging
import os
import sys
from collections.abc import AsyncIterator, Iterator, Sequence
from pathlib import Path

from skystream_ingest.clock import Clock, SystemClock
from skystream_ingest.events import PositionEvent
from skystream_ingest.recorded import ReadStats, read_events
from skystream_ingest.sources import Batch

log = logging.getLogger("skystream.replay")


class ReplaySource:
    """Hands out recorded events, one batch per original poll, with the original spacing."""

    name = "replay"

    def __init__(self, paths: Sequence[Path], speed: float, clock: Clock) -> None:
        if speed <= 0:
            raise ValueError(f"speed must be above 0, got {speed}")
        self._paths = sorted(paths, key=lambda p: p.name)  # hourly names sort by time
        self._speed = speed
        self.clock = clock
        self.stats = ReadStats()

    def _polls(self) -> Iterator[list[PositionEvent]]:
        """Consecutive recorded events with the same arrival time were one poll."""
        group: list[PositionEvent] = []
        for path in self._paths:
            for event in read_events(path, self.stats):
                if group and event.t_received != group[0].t_received:
                    yield group
                    group = []
                group.append(event)
        if group:
            yield group

    async def batches(self) -> AsyncIterator[Batch]:
        previous = None
        for group in self._polls():
            arrived = group[0].t_received
            if previous is not None:
                gap = (arrived - previous).total_seconds()
                if gap > 0:
                    await self.clock.sleep(gap / self._speed)
            previous = arrived
            now = self.clock.utcnow()
            events = [
                dataclasses.replace(
                    e,
                    source="replay",
                    t_received=now,
                    t_position=(now - (e.t_received - e.t_position)).replace(microsecond=0),
                )
                for e in group
            ]
            yield Batch(source=self.name, tier="file", events=events, dropped={})


async def run(paths: Sequence[Path], speed: float, bootstrap: str, topic: str) -> int:
    from skystream_ingest.kafka_sink import AiokafkaSink
    from skystream_ingest.publisher import BufferedPublisher

    clock: Clock = SystemClock()
    source = ReplaySource(paths, speed, clock)
    publisher = BufferedPublisher(AiokafkaSink(bootstrap, topic), clock)
    delivered = dropped = batches = 0
    try:
        async for batch in source.batches():
            result = await publisher.publish(batch.events)
            batches += 1
            delivered += result.delivered
            dropped += sum(result.dropped.values())
            if batches % 20 == 0:
                log.info("replayed %d polls, %d events delivered", batches, delivered)
    finally:
        lost = await publisher.close()
    log.info(
        "done: %d polls, %d events delivered, %d dropped, %d lost at shutdown, "
        "%d unreadable lines, truncated file: %s",
        batches,
        delivered,
        dropped,
        lost,
        source.stats.skipped,
        source.stats.truncated,
    )
    return 0 if lost == 0 else 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay recorded positions into Kafka.")
    parser.add_argument("files", nargs="+", type=Path, help="recorded .jsonl.gz files")
    parser.add_argument("--speed", type=float, default=1.0, help="1 = real time, 10 = 10x faster")
    parser.add_argument(
        "--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    )
    parser.add_argument("--topic", default="positions.v1")
    args = parser.parse_args(argv)
    if args.speed <= 0:
        parser.error("--speed must be above 0")
    missing = [str(p) for p in args.files if not p.is_file()]
    if missing:
        parser.error("not a file: " + ", ".join(missing))
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        return asyncio.run(run(args.files, args.speed, args.bootstrap, args.topic))
    except KeyboardInterrupt:
        log.info("interrupted")
        return 130


if __name__ == "__main__":
    sys.exit(main())
