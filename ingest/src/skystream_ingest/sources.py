"""What every source adapter (OpenSky, home receiver, recorded files) provides."""

from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from typing import Protocol

from skystream_ingest.events import PositionEvent


@dataclass(frozen=True)
class Batch:
    """Events from one poll or one slice of a file, plus what was dropped and why."""

    source: str
    tier: str
    events: list[PositionEvent]
    dropped: Mapping[str, int]
    credits_remaining: int | None = None
    corrected: Mapping[str, int] = field(default_factory=dict)  # kept, but with a field fixed


class SourceAdapter(Protocol):
    def batches(self) -> AsyncIterator[Batch]: ...
