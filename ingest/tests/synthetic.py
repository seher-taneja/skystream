"""Synthetic flights for the detector tests.

Each flight is a *profile*: a function from "seconds since start" to what the aircraft is doing
(track, speed, altitude, vertical rate, squawk). `fly` steps the aircraft forward one second at a
time (dead reckoning) and keeps every `spacing_s`-th report, so the same flight can be sampled at
1 s, 5 s and 60 s without changing its shape.

Units are in the names (alt_ft, gs_kt, vrate_fpm, track_deg), as everywhere in the project.
"""

import math
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from skystream_ingest.airports import Airport, AirportIndex, RunwayEnd
from skystream_ingest.alerts import Alert
from skystream_ingest.detectors import DetectorEngine
from skystream_ingest.events import PositionEvent

T0 = datetime(2026, 12, 24, 12, 0, 0, tzinfo=UTC)
SPACINGS = (1, 5, 60)  # seconds between reports
NM_PER_DEG_LAT = 60.0
ICAO24 = "a1b2c3"
CALLSIGN = "TST123"

# A made-up airport: one east-west runway (09 / 27), field elevation 500 ft.
# Landing on 09 means flying east (track 090) towards the threshold at lon -97.03.
FAKE_AIRPORT = Airport(
    ident="KFAK",
    name="Fake Field",
    lat=30.0,
    lon=-97.0,
    elevation_ft=500,
    runway_ends=(
        RunwayEnd(ident="09", lat=30.0, lon=-97.03, heading_deg=90.0),
        RunwayEnd(ident="27", lat=30.0, lon=-96.97, heading_deg=270.0),
    ),
)
THRESHOLD_09 = FAKE_AIRPORT.runway_ends[0]


@dataclass(frozen=True, slots=True)
class Sample:
    """What the aircraft is doing at one instant."""

    track_deg: float
    gs_kt: float
    alt_ft: int
    vrate_fpm: int
    on_ground: bool = False
    squawk: str = "1200"


Profile = Callable[[int], Sample]


def fly(
    profile: Profile,
    *,
    duration_s: int,
    spacing_s: int,
    start_lat: float = 30.5,
    start_lon: float = -98.5,
    icao24: str = ICAO24,
    callsign: str | None = CALLSIGN,
    t0: datetime = T0,
) -> list[PositionEvent]:
    """Reports at t = 0, spacing, 2*spacing, ... <= duration_s."""
    lat, lon = start_lat, start_lon
    events: list[PositionEvent] = []
    for t in range(duration_s + 1):
        s = profile(t)
        if t % spacing_s == 0:
            when = t0 + timedelta(seconds=t)
            events.append(
                PositionEvent(
                    icao24=icao24,
                    source="replay",
                    lat=round(lat, 6),
                    lon=round(lon, 6),
                    on_ground=s.on_ground,
                    t_position=when,
                    t_received=when + timedelta(seconds=1),
                    callsign=callsign,
                    alt_baro_ft=s.alt_ft,
                    gs_kt=s.gs_kt,
                    track_deg=round(s.track_deg % 360, 1),
                    vrate_fpm=s.vrate_fpm,
                    squawk=s.squawk,
                )
            )
        distance_nm = s.gs_kt / 3600
        lat += distance_nm * math.cos(math.radians(s.track_deg)) / NM_PER_DEG_LAT
        lon += (
            distance_nm
            * math.sin(math.radians(s.track_deg))
            / (NM_PER_DEG_LAT * math.cos(math.radians(lat)))
        )
    return events


# ---- profiles -------------------------------------------------------------------------------


def cruise_profile(alt_ft: int = 35000, track_deg: float = 90.0, gs_kt: float = 450.0) -> Profile:
    return lambda t: Sample(track_deg, gs_kt, alt_ft, 0)


def squawk_profile(code: str, from_s: int, until_s: int | None = None) -> Profile:
    """Level cruise; squawk is `code` for from_s <= t < until_s and 1200 otherwise."""

    def profile(t: int) -> Sample:
        active = t >= from_s and (until_s is None or t < until_s)
        return Sample(90.0, 450.0, 35000, 0, squawk=code if active else "1200")

    return profile


def descent_profile(start_alt_ft: int, rate_fpm: int, descend_s: int, from_s: int = 0) -> Profile:
    """Level, then `descend_s` seconds at `rate_fpm`, then level again."""

    def profile(t: int) -> Sample:
        if t < from_s:
            return Sample(90.0, 450.0, start_alt_ft, 0)
        flown = min(t - from_s, descend_s)
        alt = start_alt_ft + round(rate_fpm * flown / 60)
        return Sample(90.0, 450.0, alt, rate_fpm if t - from_s < descend_s else 0)

    return profile


# Approach to runway 09 of FAKE_AIRPORT: 8 nm out, 140 kt, 3-degree glide (300 ft per nm).
APPROACH_GS_KT = 140.0
APPROACH_START_NM = 8.0
GLIDE_FT_PER_NM = 300
FIELD_ELEVATION_FT = FAKE_AIRPORT.elevation_ft
LOW_POINT_AGL_FT = 600  # where a go-around bottoms out
CLIMB_FPM = 1500

_nm_per_deg_lon = NM_PER_DEG_LAT * math.cos(math.radians(THRESHOLD_09.lat))
APPROACH_START_LAT = THRESHOLD_09.lat
APPROACH_START_LON = THRESHOLD_09.lon - APPROACH_START_NM / _nm_per_deg_lon

Approach = Literal["landing", "go_around", "overflight"]


def distance_to_threshold_nm(t: int) -> float:
    return APPROACH_START_NM - APPROACH_GS_KT / 3600 * t


def approach_profile(
    kind: Approach,
    *,
    track_offset_deg: float = 0.0,
    climb_ft: int = 1500,
    touch_and_go: bool = False,
) -> tuple[Profile, int]:
    """(profile, duration_s) of an approach to runway 09 of FAKE_AIRPORT.

    landing:    glide down, touch down at the threshold, roll out (on_ground).
    go_around:  glide down to 600 ft above the airport at 2 nm, then climb `climb_ft` at
                1,500 fpm without ever touching down (unless touch_and_go).
    overflight: level at 3,000 ft above the airport the whole way.
    """
    track = 90.0 + track_offset_deg
    t_low = int((APPROACH_START_NM - LOW_POINT_AGL_FT / GLIDE_FT_PER_NM) / (APPROACH_GS_KT / 3600))
    t_touchdown = int(APPROACH_START_NM / (APPROACH_GS_KT / 3600)) + 1
    glide_vrate = -round(GLIDE_FT_PER_NM * APPROACH_GS_KT / 60)  # about -700 fpm

    def landing(t: int) -> Sample:
        if t >= t_touchdown:
            return Sample(track, 60.0, FIELD_ELEVATION_FT, 0, on_ground=True)
        agl = GLIDE_FT_PER_NM * max(distance_to_threshold_nm(t), 0.0)
        return Sample(track, APPROACH_GS_KT, FIELD_ELEVATION_FT + round(agl), glide_vrate)

    def go_around(t: int) -> Sample:
        if t < t_low:
            agl = GLIDE_FT_PER_NM * distance_to_threshold_nm(t)
            return Sample(track, APPROACH_GS_KT, FIELD_ELEVATION_FT + round(agl), glide_vrate)
        low = FIELD_ELEVATION_FT + LOW_POINT_AGL_FT
        if touch_and_go and t < t_low + 3:
            return Sample(track, 90.0, FIELD_ELEVATION_FT, 0, on_ground=True)
        climbed = min(round(CLIMB_FPM / 60 * (t - t_low)), climb_ft)
        still_climbing = climbed < climb_ft
        return Sample(track, APPROACH_GS_KT, low + climbed, CLIMB_FPM if still_climbing else 0)

    def overflight(t: int) -> Sample:
        return Sample(track, APPROACH_GS_KT, FIELD_ELEVATION_FT + 3000, 0)

    if kind == "landing":
        return landing, t_touchdown + 60
    if kind == "overflight":
        return overflight, t_touchdown + 60
    return go_around, t_low + round(climb_ft / (CLIMB_FPM / 60)) + 60


def fly_approach(kind: Approach, spacing_s: int, **options: object) -> list[PositionEvent]:
    profile, duration_s = approach_profile(kind, **options)  # type: ignore[arg-type]
    return fly(
        profile,
        duration_s=duration_s,
        spacing_s=spacing_s,
        start_lat=APPROACH_START_LAT,
        start_lon=APPROACH_START_LON,
    )


def orbit_profile(
    *,
    rate_dps: float = 2.0,
    alt_ft: int = 5000,
    gs_kt: float = 200.0,
    orbit_s: int = 360,
    final_track_deg: float | None = None,
    reverse_after_s: int | None = None,
) -> Profile:
    """Turn at `rate_dps` degrees per second for `orbit_s`, then fly straight.

    reverse_after_s: turn the other way after that many seconds (an S-curve).
    """

    def profile(t: int) -> Sample:
        if t >= orbit_s:
            track = final_track_deg if final_track_deg is not None else (rate_dps * orbit_s)
            return Sample(track, gs_kt, alt_ft, 0)
        if reverse_after_s is not None and t >= reverse_after_s:
            track = rate_dps * reverse_after_s - rate_dps * (t - reverse_after_s)
        else:
            track = rate_dps * t
        return Sample(track, gs_kt, alt_ft, 0)

    return profile


def big_box_profile(leg_s: int = 100, gs_kt: float = 600.0, alt_ft: int = 6000) -> Profile:
    """Four legs, 90-degree corners: 360 degrees of turning in 400 s, but spread over ~17 nm."""

    def profile(t: int) -> Sample:
        return Sample(90.0 * (t // leg_s), gs_kt, alt_ft, 0)

    return profile


# ---- helpers used by the tests ----------------------------------------------------------------


def make_engine(airports: Iterable[Airport] = (FAKE_AIRPORT,)) -> DetectorEngine:
    return DetectorEngine(AirportIndex(airports))


def feed(engine: DetectorEngine, events: Iterable[PositionEvent]) -> list[Alert]:
    """Everything the engine emitted, in order."""
    emitted: list[Alert] = []
    for event in events:
        emitted.extend(engine.process(event))
    return emitted


def run(
    events: Iterable[PositionEvent], airports: Iterable[Airport] = (FAKE_AIRPORT,)
) -> list[Alert]:
    return feed(make_engine(airports), events)


def latest(alerts: Iterable[Alert]) -> dict[str, Alert]:
    """The last state emitted for each alert ID."""
    return {a.alert_id: a for a in alerts}


def statuses(alerts: Iterable[Alert], alert_id: str) -> list[str]:
    return [a.status for a in alerts if a.alert_id == alert_id]


def of_kind(alerts: Iterable[Alert], kind: str) -> list[Alert]:
    return [a for a in alerts if a.kind == kind]
