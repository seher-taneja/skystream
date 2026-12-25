"""The detector engine: one state object per aircraft, four rules, stable alert IDs.

Milestone 5a: only the interface exists. Every method raises NotImplementedError so the
tests in tests/test_detector_*.py fail for the right reason. 5b implements it.
"""

from datetime import datetime

from skystream_ingest.airports import AirportIndex
from skystream_ingest.alerts import Alert
from skystream_ingest.events import PositionEvent

HISTORY_MAX_AGE_S = 600  # the longest window any rule needs
HISTORY_MAX_REPORTS = 60
FORGET_AFTER_S = 360  # an aircraft not seen for 6 minutes is forgotten


class DetectorEngine:
    def __init__(self, airports: AirportIndex | None = None) -> None:
        self._airports = airports

    def process(self, event: PositionEvent) -> list[Alert]:
        """Feed one report. Returns every alert opened, updated or closed because of it."""
        raise NotImplementedError("Milestone 5b")

    def expire(self, now: datetime) -> list[Alert]:
        """Forget aircraft not seen for 6 minutes; their open alerts are closed and returned."""
        raise NotImplementedError("Milestone 5b")

    def history(self, icao24: str) -> tuple[PositionEvent, ...]:
        """The reports currently kept for one aircraft (oldest first)."""
        raise NotImplementedError("Milestone 5b")

    @property
    def tracked_aircraft(self) -> int:
        raise NotImplementedError("Milestone 5b")
