"""Rapid-descent rule (written by Claude, to be reviewed by Seher).

Fires when the aircraft descends faster than 5,000 ft/min, above 10,000 ft, and keeps doing so
for at least 30 seconds of reports.

States (the whole machine is "is there a run of qualifying reports, and is the alert open"):

    idle     no run of qualifying reports
    running  a run has started at `_run_start`, but 30 s are not yet covered
    open     the run covers 30 s or more; the alert is open and is updated on every report

A report with no vertical rate or no altitude is not evidence either way: it ends a run that has
not been confirmed yet (so a sparse run never counts as "sustained"), and leaves an open alert
as it is.
"""

from datetime import datetime, timedelta
from enum import StrEnum

from skystream_ingest.alerts import Alert, AlertSlot
from skystream_ingest.events import PositionEvent

MAX_VRATE_FPM = -5000  # strictly below this
MIN_ALT_FT = 10000  # strictly above this
SUSTAIN = timedelta(seconds=30)


class State(StrEnum):
    IDLE = "idle"
    RUNNING = "running"
    OPEN = "open"


def qualifies(vrate_fpm: int, alt_baro_ft: int) -> bool:
    return vrate_fpm < MAX_VRATE_FPM and alt_baro_ft > MIN_ALT_FT


class RapidDescentRule:
    __slots__ = ("_run_start", "_slot", "state")

    def __init__(self, icao24: str) -> None:
        self._slot = AlertSlot("rapid_descent", icao24)
        self.state = State.IDLE
        self._run_start: datetime | None = None

    def step(self, event: PositionEvent, callsign: str | None) -> list[Alert]:
        vrate, alt = event.vrate_fpm, event.alt_baro_ft
        if vrate is None or alt is None:
            if self.state is State.RUNNING:
                self._reset()
            return []

        if not qualifies(vrate, alt):
            alerts = []
            if self._slot.is_open:
                alerts.append(self._slot.close(event.t_position, callsign, event))
            self._reset()
            return alerts

        if self._run_start is None:
            self._run_start = event.t_position
            self.state = State.RUNNING

        if self._slot.is_open:
            return [self._slot.update(event, callsign)]
        if event.t_position - self._run_start >= SUSTAIN:
            self.state = State.OPEN
            reason = (
                f"Descending at {-vrate:,} ft/min at {alt:,} ft, "
                f"sustained for {(event.t_position - self._run_start).seconds} seconds."
            )
            return [
                self._slot.open(event, t_start=self._run_start, reason=reason, callsign=callsign)
            ]
        return []

    def close(self, when: datetime, callsign: str | None) -> list[Alert]:
        alerts = [self._slot.close(when, callsign)] if self._slot.is_open else []
        self._reset()
        return alerts

    def _reset(self) -> None:
        self.state = State.IDLE
        self._run_start = None
