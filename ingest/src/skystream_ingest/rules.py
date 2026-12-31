"""Three of the four rules (the fourth, rapid descent, is in rapid_descent.py).

Every rule is a small state machine with named states and the same two methods:

    step(event, callsign)  -> the alerts opened, updated or closed by this report
    close(when, callsign)  -> close any open alert (used when an aircraft is forgotten)

Rules keep only a few numbers of their own, so memory stays bounded per aircraft.
"""

import re
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Protocol

from skystream_ingest.airports import Airport, AirportIndex, RunwayEnd
from skystream_ingest.alerts import Alert, AlertSlot
from skystream_ingest.events import PositionEvent
from skystream_ingest.geo import BoundingBox, haversine_nm


class Rule(Protocol):
    def step(self, event: PositionEvent, callsign: str | None) -> list[Alert]: ...

    def close(self, when: datetime, callsign: str | None) -> list[Alert]: ...


# ---- emergency squawk -----------------------------------------------------------------------

EMERGENCY_CODES = {"7500": "hijacking", "7600": "radio failure", "7700": "general emergency"}
CONFIRM_REPORTS = 2  # reports in a row with an emergency code
CLEAR_REPORTS = 2  # reports in a row with a normal code


class SquawkRule:
    """Squawk 7500, 7600 or 7700 in two reports in a row opens an alert; two normal codes in a
    row close it. A report with no squawk is unknown and changes nothing.

    States: idle (no run) -> counting (some emergency reports, not yet two) -> open -> closing
    (open, but a normal code was just seen). The counters below encode the state.
    """

    __slots__ = ("_code", "_emergency_run", "_normal_run", "_run_start", "_slot")

    def __init__(self, icao24: str) -> None:
        self._slot = AlertSlot("emergency_squawk", icao24)
        self._emergency_run = 0
        self._normal_run = 0
        self._run_start: datetime | None = None
        self._code = ""

    def step(self, event: PositionEvent, callsign: str | None) -> list[Alert]:
        squawk = event.squawk
        if squawk is None:
            return []

        if squawk in EMERGENCY_CODES:
            self._normal_run = 0
            if self._emergency_run == 0:
                self._run_start = event.t_position
            self._emergency_run += 1
            self._code = squawk
            if self._slot.is_open:
                return [self._slot.update(event, callsign)]
            if self._emergency_run >= CONFIRM_REPORTS:
                assert self._run_start is not None
                reason = (
                    f"Transponder squawk {squawk} ({EMERGENCY_CODES[squawk]}) "
                    f"in {self._emergency_run} consecutive reports."
                )
                opened = self._slot.open(
                    event, t_start=self._run_start, reason=reason, callsign=callsign
                )
                return [opened]
            return []

        # a normal code
        self._emergency_run = 0
        self._run_start = None
        if not self._slot.is_open:
            return []
        self._normal_run += 1
        if self._normal_run >= CLEAR_REPORTS:
            self._normal_run = 0
            return [self._slot.close(event.t_position, callsign, event)]
        return []

    def close(self, when: datetime, callsign: str | None) -> list[Alert]:
        alerts = [self._slot.close(when, callsign)] if self._slot.is_open else []
        self._emergency_run = self._normal_run = 0
        self._run_start = None
        return alerts


# ---- holding --------------------------------------------------------------------------------

HOLD_TURN_DEG = 360.0  # total turning, in one direction
HOLD_WINDOW = timedelta(minutes=8)
HOLD_RADIUS_NM = 10.0  # all positions within this distance of their centre
HOLD_MIN_ALT_FT = 3000
HOLD_SAMPLE_GAP = timedelta(seconds=8)  # one sample per 8 s at most: 480 s / 8 s = 60 samples
HOLD_MAX_SAMPLES = 60
HOLD_CLOSE_AFTER = timedelta(minutes=4)  # not turning for this long closes the alert


def turn_between(previous_deg: float, current_deg: float) -> float:
    """Signed change of heading, -180 (exclusive) to +180: 359 -> 1 is +2, not -358."""
    return (current_deg - previous_deg + 540.0) % 360.0 - 180.0


@dataclass(frozen=True, slots=True)
class _Sample:
    t: datetime
    lat: float
    lon: float
    alt_ft: int | None
    turned_deg: float  # running total of signed turning up to this sample


class HoldingRule:
    """The track turns through 360 degrees or more in one direction within 8 minutes, staying
    within 10 nm of one point, above 3,000 ft.

    The rule keeps its own thinned-out track (at most one sample per 8 s, at most 60 samples):
    at 1 s spacing the general 60-report history covers only a minute, too little for a hold.

    How it decides: it keeps a running total of signed turning. Looking back from the newest
    sample, it finds the shortest stretch whose total turning reaches 360 degrees, and checks the
    positions in that stretch are within 10 nm of their average position. A weaving path (right
    200, left 200) never adds up, and a long straight leg between turns spreads the positions
    too far apart.

    Only judged for receiver data or inside the focus area (the design's "focus area or receiver
    data only"). States: idle -> open (updated while the test holds) -> closing (open, test
    failing; closes after 4 minutes of failing).
    """

    __slots__ = ("_focus", "_last_ok", "_last_track", "_samples", "_slot", "_turned")

    def __init__(self, icao24: str, focus: BoundingBox | None) -> None:
        self._focus = focus
        self._slot = AlertSlot("holding", icao24)
        self._samples: deque[_Sample] = deque(maxlen=HOLD_MAX_SAMPLES)
        self._turned = 0.0
        self._last_ok: datetime | None = None
        self._last_track = 0.0

    def step(self, event: PositionEvent, callsign: str | None) -> list[Alert]:
        if event.on_ground or event.track_deg is None or not self._in_scope(event):
            return []
        if self._samples and event.t_position - self._samples[-1].t < HOLD_SAMPLE_GAP:
            return []

        if self._samples:
            previous_track = self._last_track
            self._turned += turn_between(previous_track, event.track_deg)
        self._last_track = event.track_deg
        self._samples.append(
            _Sample(event.t_position, event.lat, event.lon, event.alt_baro_ft, self._turned)
        )
        while self._samples[0].t < event.t_position - HOLD_WINDOW:
            self._samples.popleft()

        found = self._turning_stretch(event)
        if found is not None:
            start, net, radius = found
            self._last_ok = event.t_position
            if self._slot.is_open:
                return [self._slot.update(event, callsign)]
            side = "right" if net > 0 else "left"
            minutes = (event.t_position - start.t).total_seconds() / 60
            reason = (
                f"Track turned at least {HOLD_TURN_DEG:.0f} degrees ({side}, {abs(net):.0f} total) "
                f"in {minutes:.1f} minutes inside {radius:.1f} nm of one point at "
                f"{event.alt_baro_ft or 0:,} ft."
            )
            return [self._slot.open(event, t_start=start.t, reason=reason, callsign=callsign)]

        if (
            self._slot.is_open
            and self._last_ok is not None
            and event.t_position - self._last_ok >= HOLD_CLOSE_AFTER
        ):
            return self.close(event.t_position, callsign)
        return []

    def _in_scope(self, event: PositionEvent) -> bool:
        """Holding is judged only where reports are frequent enough: receiver data, or inside the
        focus area (a world-wide snapshot is too sparse and sees every orbiting survey plane)."""
        focus = self._focus
        if focus is None or event.source == "receiver":
            return True
        return focus.lamin <= event.lat <= focus.lamax and focus.lomin <= event.lon <= focus.lomax

    def _turning_stretch(self, event: PositionEvent) -> tuple[_Sample, float, float] | None:
        alt = event.alt_baro_ft
        if alt is None or alt <= HOLD_MIN_ALT_FT:
            return None
        samples = self._samples
        newest = samples[-1]
        for index in range(len(samples) - 2, -1, -1):
            net = newest.turned_deg - samples[index].turned_deg
            if abs(net) < HOLD_TURN_DEG:
                continue
            stretch = list(samples)[index:]
            if any(s.alt_ft is not None and s.alt_ft <= HOLD_MIN_ALT_FT for s in stretch):
                return None
            radius = _radius_nm(stretch)
            if radius > HOLD_RADIUS_NM:
                return None
            return samples[index], net, radius
        return None

    def close(self, when: datetime, callsign: str | None) -> list[Alert]:
        alerts = [self._slot.close(when, callsign)] if self._slot.is_open else []
        self._samples.clear()
        self._turned = 0.0
        self._last_ok = None
        return alerts


def _radius_nm(samples: list[_Sample]) -> float:
    """Largest distance from the average position of the samples."""
    centre_lat = sum(s.lat for s in samples) / len(samples)
    centre_lon = sum(s.lon for s in samples) / len(samples)
    return max(haversine_nm(s.lat, s.lon, centre_lat, centre_lon) for s in samples)


# ---- go-around ------------------------------------------------------------------------------

GA_RADIUS_NM = 10.0  # of a runway threshold
GA_HEADING_TOLERANCE_DEG = 20.0
GA_LOW_AGL_FT = 1000  # below this above the airport the approach counts as low
GA_CLIMB_FT = 500  # climb above the lowest point that confirms the go-around
GA_GIVE_UP = timedelta(minutes=5)  # a low approach that neither lands nor climbs is dropped
GA_SUPPRESS = timedelta(minutes=10)  # after a report on the ground (landing or take-off roll)
GA_MIN_CLOSING_NM = 0.5  # while low, the aircraft must get at least this much closer to the runway
GA_MAX_CLIMB_FPM = 8000  # a faster rise than this between reports is a bad altitude reading
GA_MIN_SPEED_KT = 110  # an airliner never flies slower than this on a go-around; trainers do
# An airline's three-letter code and a flight number: SWA123, QTR4F. Not a registration: N54067.
AIRLINE_CALLSIGN = re.compile(r"[A-Z]{3}[0-9][A-Z0-9]{0,4}")
GA_OPEN_FOR = timedelta(minutes=3)  # an open go-around alert is closed this long after it opened


class GoAroundState(StrEnum):
    IDLE = "idle"
    LOW = "low"  # on a low approach, waiting to see whether it climbs
    OPEN = "open"  # climbed 500 ft: go-around confirmed, alert open


def heading_difference(a_deg: float, b_deg: float) -> float:
    """Absolute angle between two headings, 0 to 180."""
    return abs(turn_between(a_deg, b_deg))


@dataclass(frozen=True, slots=True)
class _Approach:
    airport: Airport
    runway: RunwayEnd


class GoAroundRule:
    """Within 10 nm of a runway threshold, track within 20 degrees of the runway direction, gets
    below 1,000 ft above the airport, then climbs 500 ft or more above its lowest point without
    ever reporting on the ground.

    It must be a real approach: the aircraft is descending (negative vertical rate) when it first
    gets low, and while low it gets at least 0.5 nm closer to the threshold. Without that, every
    take-off climb-out from a runway would look like a go-around (on the recorded day, 7 in 10
    of the first version's alerts were departures).

    Only airline flights (Seher's decision, see ADR-006): the callsign is an airline code with a
    flight number, and no report while low is slower than 110 kt. The callsign alone is not
    enough, because flight schools use such codes too (CXK145), but their aircraft are slow. A
    speed below 110 kt also gives away an airliner that has landed without reporting it.

    States: idle -> low (entered when all of the first conditions hold) -> open (climbed 500 ft,
    having closed in on the runway) -> idle again (a report on the ground, 10 nm from the
    threshold, or 3 minutes after the alert opened). `low` drops back to idle on a report on the
    ground, beyond 10 nm, or after 5 minutes.

    After any report on the ground the rule stays idle for 10 minutes, so the climb-out of a
    normal take-off (or of a touch-and-go) is not mistaken for a go-around.
    """

    __slots__ = (
        "_approach",
        "_closest_nm",
        "_entry_nm",
        "_low_alt",
        "_low_t",
        "_opened_at",
        "_slot",
        "_slowest_kt",
        "_suppress_until",
        "airports",
        "state",
    )

    def __init__(self, icao24: str, airports: AirportIndex | None) -> None:
        self.airports = airports
        self._slot = AlertSlot("go_around", icao24)
        self.state = GoAroundState.IDLE
        self._approach: _Approach | None = None
        self._low_alt = 0
        self._low_t: datetime | None = None
        self._opened_at: datetime | None = None
        self._entry_nm = 0.0  # distance to the threshold when the aircraft first got low
        self._closest_nm = 0.0  # closest it has been to the threshold since
        self._slowest_kt: float | None = None  # while low; None = no speed reported yet
        self._suppress_until: datetime | None = None

    def step(self, event: PositionEvent, callsign: str | None) -> list[Alert]:
        if self.airports is None:
            return []

        if event.on_ground:
            self._suppress_until = event.t_position + GA_SUPPRESS
            return self._finish(event.t_position, callsign, event)

        alt = event.alt_baro_ft
        if self.state is GoAroundState.IDLE:
            if self._suppress_until is not None and event.t_position < self._suppress_until:
                return []
            approach = self._find_low_approach(event)
            if approach is not None and alt is not None:
                self._approach = approach
                self._low_alt = alt
                self._low_t = event.t_position
                self._slowest_kt = event.gs_kt
                self._entry_nm = self._closest_nm = haversine_nm(
                    event.lat, event.lon, approach.runway.lat, approach.runway.lon
                )
                self.state = GoAroundState.LOW
            return []

        assert self._approach is not None and self._low_t is not None
        runway = self._approach.runway
        distance = haversine_nm(event.lat, event.lon, runway.lat, runway.lon)
        if distance > GA_RADIUS_NM:
            return self._finish(event.t_position, callsign, event)

        if self.state is GoAroundState.OPEN:
            assert self._opened_at is not None
            if event.t_position - self._opened_at >= GA_OPEN_FOR:
                return self._finish(event.t_position, callsign, event)
            return [self._slot.update(event, callsign)]

        # low
        if event.gs_kt is not None:
            known = self._slowest_kt
            self._slowest_kt = event.gs_kt if known is None else min(known, event.gs_kt)
        if event.t_position - self._low_t > GA_GIVE_UP and alt is not None and alt >= self._low_alt:
            self._reset()
            return []
        if alt is None:
            return []
        self._closest_nm = min(self._closest_nm, distance)
        if alt < self._low_alt:
            self._low_alt, self._low_t = alt, event.t_position
        climbed = alt - self._low_alt
        if climbed < GA_CLIMB_FT:
            return []
        elapsed_min = max((event.t_position - self._low_t).total_seconds(), 30.0) / 60
        if climbed / elapsed_min > GA_MAX_CLIMB_FPM:
            return []  # e.g. 1,250 ft to 33,500 ft in a minute: a wrong reading, not a climb
        if self._entry_nm - self._closest_nm < GA_MIN_CLOSING_NM:
            return []  # it never closed in on the runway: not an approach
        if callsign is None or not AIRLINE_CALLSIGN.fullmatch(callsign):
            return []  # not an airline flight
        if self._slowest_kt is None or self._slowest_kt < GA_MIN_SPEED_KT:
            return []  # a small aircraft, or one that is on the runway
        airport = self._approach.airport
        reason = (
            f"Went around at {airport.ident} runway {runway.ident}: descended to "
            f"{max(self._low_alt - airport.elevation_ft, 0):,} ft above the airport, then climbed "
            f"{climbed:,} ft without landing."
        )
        self.state = GoAroundState.OPEN
        self._opened_at = event.t_position
        return [self._slot.open(event, t_start=self._low_t, reason=reason, callsign=callsign)]

    def _find_low_approach(self, event: PositionEvent) -> _Approach | None:
        """The nearest runway end this report is low on, aligned with, and close to (or None)."""
        alt, track = event.alt_baro_ft, event.track_deg
        if alt is None or track is None or self.airports is None:
            return None
        if event.vrate_fpm is None or event.vrate_fpm >= 0:
            return None  # not descending: a take-off climb-out, or level flight
        best: tuple[float, _Approach] | None = None
        for airport in self.airports.near(event.lat, event.lon):
            if alt - airport.elevation_ft >= GA_LOW_AGL_FT:
                continue  # cheap test first: most aircraft near airports are high
            for runway in airport.runway_ends:
                if heading_difference(track, runway.heading_deg) > GA_HEADING_TOLERANCE_DEG:
                    continue
                distance = haversine_nm(event.lat, event.lon, runway.lat, runway.lon)
                if distance <= GA_RADIUS_NM and (best is None or distance < best[0]):
                    best = (distance, _Approach(airport, runway))
        return None if best is None else best[1]

    def _finish(
        self, when: datetime, callsign: str | None, event: PositionEvent | None
    ) -> list[Alert]:
        alerts = [self._slot.close(when, callsign, event)] if self._slot.is_open else []
        self._reset()
        return alerts

    def close(self, when: datetime, callsign: str | None) -> list[Alert]:
        return self._finish(when, callsign, None)

    def _reset(self) -> None:
        self.state = GoAroundState.IDLE
        self._approach = None
        self._low_t = None
        self._opened_at = None
