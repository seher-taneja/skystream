"""Reading recorded files (gzipped JSON lines, one event per line)."""

import gzip
import json
import logging
import zlib
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from skystream_ingest.events import ContractError, PositionEvent

log = logging.getLogger(__name__)


@dataclass
class ReadStats:
    skipped: int = 0  # lines that were not valid events
    truncated: bool = False  # the file ended in the middle (for example the process was killed)


def read_events(path: Path, stats: ReadStats | None = None) -> Iterator[PositionEvent]:
    """Yield every valid event in one recorded file, in file order.

    Damaged input never raises: bad lines are skipped and counted, and a file cut off mid-write
    yields everything that could be decompressed before the cut.
    """
    stats = stats if stats is not None else ReadStats()
    try:
        with gzip.open(path, "rt", encoding="utf-8") as lines:
            for line in lines:
                text = line.strip()
                if not text:
                    continue
                try:
                    data = json.loads(text)
                    if not isinstance(data, dict):
                        raise ValueError("not an object")
                    yield PositionEvent.from_dict(data)
                except ValueError, ContractError:
                    stats.skipped += 1
    except EOFError, gzip.BadGzipFile, zlib.error, UnicodeDecodeError:
        stats.truncated = True
        log.warning("%s ends early or is damaged; used everything before that point", path.name)
