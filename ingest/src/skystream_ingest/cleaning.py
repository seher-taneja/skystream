"""Cleaning rules from docs/design.md: drop stale, duplicate and physically impossible reports.

Every drop is counted by reason so nothing disappears silently.
"""

from collections.abc import Iterable
from dataclasses import dataclass, field

from skystream_ingest.events import PositionEvent
from skystream_ingest.geo import haversine_nm

MAX_SPEED_KT = 1000.0  # design: an implied speed above this between two reports is impossible
MIN_DT_S = 1.0  # floor on the time gap so tiny gaps do not turn noise into huge speeds
RESET_AFTER_JUMPS = 3  # my addition: after this many jump drops in a row, trust the new position
FORGET_AFTER_S = 30 * 60  # my addition: forget aircraft not seen for this long (bounds memory)


@dataclass
class _Track:
    lat: float
    lon: float
    t_position: float  # unix seconds of the last accepted report
    last_seen: float  # newest t_position we have seen, accepted or not
    jumps: int = 0


@dataclass
class CleanResult:
    events: list[PositionEvent] = field(default_factory=list)
    dropped: dict[str, int] = field(default_factory=dict)

    def _drop(self, reason: str) -> None:
        self.dropped[reason] = self.dropped.get(reason, 0) + 1


class Cleaner:
    """Remembers the last accepted report of each aircraft and judges new ones against it."""

    def __init__(self) -> None:
        self._tracks: dict[str, _Track] = {}

    @property
    def tracked(self) -> int:
        return len(self._tracks)

    def clean(self, events: Iterable[PositionEvent]) -> CleanResult:
        result = CleanResult()
        newest = 0.0
        for event in events:
            t = event.t_position.timestamp()
            newest = max(newest, t)
            track = self._tracks.get(event.icao24)
            if track is None:
                self._tracks[event.icao24] = _Track(event.lat, event.lon, t, t)
                result.events.append(event)
                continue
            if t <= track.t_position:
                result._drop("stale_or_duplicate")
                continue
            distance = haversine_nm(track.lat, track.lon, event.lat, event.lon)
            hours = max(t - track.t_position, MIN_DT_S) / 3600.0
            if distance / hours > MAX_SPEED_KT:
                track.jumps += 1
                track.last_seen = max(track.last_seen, t)
                if track.jumps < RESET_AFTER_JUMPS:
                    result._drop("position_jump")
                    continue
            self._tracks[event.icao24] = _Track(event.lat, event.lon, t, t)
            result.events.append(event)
        self._forget_old(newest)
        return result

    def _forget_old(self, now: float) -> None:
        if now == 0.0:
            return
        stale = [k for k, v in self._tracks.items() if now - v.last_seen > FORGET_AFTER_S]
        for key in stale:
            del self._tracks[key]
