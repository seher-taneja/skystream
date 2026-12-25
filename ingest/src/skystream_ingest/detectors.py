"""The detector engine: one state object per aircraft, four rules, stable alert IDs.

    engine.process(report)  -> alerts opened, updated or closed by this report
    engine.expire(now)      -> forget aircraft not seen for 6 minutes (closing their alerts)

Reports are handled in event-time order per aircraft: a report that is not newer than the newest
one already processed (older, or a duplicate) is ignored by the rules; the database writer has
already stored it.
"""

from collections import deque
from datetime import datetime, timedelta

from skystream_ingest.airports import AirportIndex
from skystream_ingest.alerts import Alert
from skystream_ingest.config import DEFAULT_FOCUS
from skystream_ingest.events import PositionEvent
from skystream_ingest.geo import BoundingBox
from skystream_ingest.rapid_descent import RapidDescentRule
from skystream_ingest.rules import GoAroundRule, HoldingRule, Rule, SquawkRule

HISTORY_MAX_AGE_S = 600  # the longest window any rule needs
HISTORY_MAX_REPORTS = 60
FORGET_AFTER_S = 360  # an aircraft not seen for 6 minutes is forgotten


class _AircraftState:
    """Everything remembered about one aircraft."""

    __slots__ = ("callsign", "history", "newest", "rules")

    def __init__(
        self, icao24: str, airports: AirportIndex | None, focus: BoundingBox | None
    ) -> None:
        # the most recent reports: at most 60, none older than 10 minutes before the newest
        self.history: deque[PositionEvent] = deque(maxlen=HISTORY_MAX_REPORTS)
        self.newest: datetime | None = None
        self.callsign: str | None = None
        self.rules: tuple[Rule, ...] = (
            SquawkRule(icao24),
            RapidDescentRule(icao24),
            GoAroundRule(icao24, airports),
            HoldingRule(icao24, focus),
        )


class DetectorEngine:
    def __init__(
        self,
        airports: AirportIndex | None = None,
        focus: BoundingBox | None = DEFAULT_FOCUS,
    ) -> None:
        """`focus`: the area where holding is judged for world-snapshot data (None = everywhere)."""
        self._airports = airports
        self._focus = focus
        self._states: dict[str, _AircraftState] = {}
        self.ignored_reports = 0  # reports skipped because they were not newer (running total)

    def process(self, event: PositionEvent) -> list[Alert]:
        """Feed one report. Returns every alert opened, updated or closed because of it."""
        state = self._states.get(event.icao24)
        if state is None:
            state = self._states[event.icao24] = _AircraftState(
                event.icao24, self._airports, self._focus
            )
        if state.newest is not None and event.t_position <= state.newest:
            self.ignored_reports += 1
            return []  # older than, or the same as, what was already processed

        state.newest = event.t_position
        if event.callsign is not None:
            state.callsign = event.callsign
        state.history.append(event)
        oldest_kept = event.t_position - timedelta(seconds=HISTORY_MAX_AGE_S)
        while state.history[0].t_position < oldest_kept:
            state.history.popleft()

        alerts: list[Alert] = []
        for rule in state.rules:
            alerts.extend(rule.step(event, state.callsign))
        return alerts

    def expire(self, now: datetime) -> list[Alert]:
        """Forget aircraft not seen for 6 minutes; their open alerts are closed and returned."""
        limit = timedelta(seconds=FORGET_AFTER_S)
        closed: list[Alert] = []
        for icao24 in [
            icao24
            for icao24, state in self._states.items()
            if state.newest is not None and now - state.newest >= limit
        ]:
            state = self._states.pop(icao24)
            for rule in state.rules:
                closed.extend(rule.close(now, state.callsign))
        return closed

    def history(self, icao24: str) -> tuple[PositionEvent, ...]:
        """The reports currently kept for one aircraft (oldest first)."""
        state = self._states.get(icao24)
        return () if state is None else tuple(state.history)

    @property
    def tracked_aircraft(self) -> int:
        return len(self._states)

    def kept_reports(self) -> int:
        """Reports held in the per-aircraft histories (a measure of how much memory state uses)."""
        return sum(len(state.history) for state in self._states.values())
