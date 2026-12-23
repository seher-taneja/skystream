"""Writes every cleaned event to gzipped JSON-lines files, one file per UTC hour.

The file for 18:00-18:59 UTC on 14 Dec 2026 is positions-2026-12-14T18.jsonl.gz. Files are
appended to, never overwritten, and flushed after every batch, so a crash loses at most the
batch being written and everything before it stays readable.
"""

import gzip
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from skystream_ingest.clock import Clock
from skystream_ingest.events import PositionEvent


class EventRecorder(Protocol):
    def record(self, events: Sequence[PositionEvent]) -> None: ...

    def close(self) -> None: ...


class HourlyRecorder:
    def __init__(self, directory: Path, clock: Clock) -> None:
        self._directory = directory
        self._clock = clock
        self._hour: str | None = None
        self._file: gzip.GzipFile | None = None

    def record(self, events: Sequence[PositionEvent]) -> None:
        if not events:
            return
        hour = self._clock.utcnow().strftime("%Y-%m-%dT%H")
        file = self._file
        if hour != self._hour or file is None:
            self.close()
            self._directory.mkdir(parents=True, exist_ok=True)
            path = self._directory / f"positions-{hour}.jsonl.gz"
            file = gzip.GzipFile(path, "ab", compresslevel=6)
            self._file = file
            self._hour = hour
        lines = "".join(json.dumps(e.to_dict(), separators=(",", ":")) + "\n" for e in events)
        file.write(lines.encode("utf-8"))
        file.flush()

    def close(self) -> None:
        file, self._file = self._file, None
        if file is not None:
            file.close()
