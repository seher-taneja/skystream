"""What every rule shares: ordering, duplicates, missing fields, stable IDs, the alert lifecycle,
bounded memory, forgetting aircraft, and the airport grid."""

import random
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest

from skystream_ingest.airports import Airport, AirportIndex
from skystream_ingest.alerts import make_alert_id
from skystream_ingest.detectors import (
    FORGET_AFTER_S,
    HISTORY_MAX_AGE_S,
    HISTORY_MAX_REPORTS,
    DetectorEngine,
)
from skystream_ingest.events import PositionEvent
from skystream_ingest.schema import alert_violations
from tests.synthetic import (
    ICAO24,
    T0,
    Sample,
    cruise_profile,
    descent_profile,
    feed,
    fly,
    fly_approach,
    latest,
    make_engine,
    orbit_profile,
    run,
    squawk_profile,
    statuses,
)

pytestmark = pytest.mark.xfail(
    raises=NotImplementedError, reason="the detectors are written in Milestone 5b"
)


def emergency(spacing: int = 5, until_s: int | None = 420) -> list[PositionEvent]:
    return fly(squawk_profile("7700", 120, until_s), duration_s=900, spacing_s=spacing)


# ---- ordering and duplicates ----------------------------------------------------------------


def test_a_late_report_older_than_the_newest_is_ignored_by_the_rules() -> None:
    clean = emergency()
    expected = run(clean)
    stale_normal = replace(
        clean[30], t_position=clean[30].t_position - timedelta(seconds=7), squawk="1200"
    )
    # the stale report arrives in the middle of the emergency: it must not break the run
    messy = [*clean[:30], stale_normal, *clean[30:]]
    assert run(messy) == expected


def test_a_late_emergency_report_cannot_create_an_alert() -> None:
    quiet = fly(cruise_profile(), duration_s=600, spacing_s=5)
    stale = [
        replace(quiet[5], squawk="7700", t_position=quiet[5].t_position - timedelta(seconds=1)),
        replace(quiet[5], squawk="7700", t_position=quiet[5].t_position - timedelta(seconds=2)),
    ]
    assert run([*quiet[:10], *stale, *quiet[10:]]) == []


def test_a_duplicate_report_changes_nothing() -> None:
    events = emergency()
    doubled = [e for event in events for e in (event, event)]
    assert run(doubled) == run(events)


def test_two_copies_of_one_report_are_not_two_reports_in_a_row() -> None:
    quiet = fly(cruise_profile(), duration_s=100, spacing_s=5)
    one_report = replace(quiet[4], squawk="7700")
    assert run([*quiet[:4], one_report, one_report, *quiet[5:]]) == []


# ---- missing fields -------------------------------------------------------------------------


def test_missing_fields_never_raise_and_alerts_stay_valid() -> None:
    rng = random.Random(20261224)
    flights = [
        emergency(5),
        fly(descent_profile(25000, -6000, 140), duration_s=300, spacing_s=5),
        fly(orbit_profile(orbit_s=360), duration_s=360, spacing_s=5),
        fly_approach("go_around", 5),
    ]
    optional = ("alt_baro_ft", "squawk", "track_deg", "vrate_fpm", "gs_kt", "callsign")
    for events in flights:
        for _ in range(5):
            damaged = []
            for e in events:
                blanks: dict[str, Any] = {f: None for f in optional if rng.random() < 0.3}
                damaged.append(replace(e, **blanks))
            for alert in run(damaged):
                assert alert_violations(alert.to_dict()) == []


# ---- stable IDs -----------------------------------------------------------------------------


def test_replaying_the_same_reports_gives_the_same_alert_ids() -> None:
    flights = [
        emergency(5),
        fly(descent_profile(25000, -6000, 140), duration_s=300, spacing_s=5),
        fly(orbit_profile(orbit_s=360), duration_s=360, spacing_s=5),
        fly_approach("go_around", 5),
    ]
    for events in flights:
        first = run(events)
        again = run(events)  # a fresh engine, as after a restart
        assert first, "the flight should raise an alert"
        assert again == first
        assert {a.alert_id for a in again} == {a.alert_id for a in first}


def test_reprocessing_in_the_same_engine_emits_nothing_new() -> None:
    engine = make_engine()
    events = emergency(5)
    first = feed(engine, events)
    assert first
    assert feed(engine, events) == []  # every report is now older than or equal to the newest


def test_the_id_depends_on_aircraft_type_and_start_time() -> None:
    a = make_alert_id("go_around", "a1b2c3", T0)
    assert a == make_alert_id("go_around", "a1b2c3", T0)
    assert a != make_alert_id("go_around", "a1b2c4", T0)
    assert a != make_alert_id("holding", "a1b2c3", T0)
    assert a != make_alert_id("go_around", "a1b2c3", T0 + timedelta(seconds=1))


def test_two_separate_emergencies_of_one_aircraft_get_two_ids() -> None:
    first, second = squawk_profile("7700", 100, 300), squawk_profile("7700", 700, 900)

    def profile(t: int) -> Sample:
        return second(t) if t >= 500 else first(t)

    alerts = run(fly(profile, duration_s=1100, spacing_s=5))
    assert len(latest(alerts)) == 2
    assert all(statuses(alerts, i)[-1] == "closed" for i in latest(alerts))


def test_different_aircraft_do_not_interfere() -> None:
    a = fly(squawk_profile("7700", 120), duration_s=300, spacing_s=5, icao24="aaaaaa")
    b = fly(cruise_profile(), duration_s=300, spacing_s=5, icao24="bbbbbb")
    interleaved = [e for pair in zip(a, b, strict=True) for e in pair]
    (alert,) = latest(run(interleaved)).values()
    assert alert.icao24 == "aaaaaa"


# ---- lifecycle and contents ------------------------------------------------------------------


def test_one_ongoing_event_is_one_alert_that_opens_updates_and_closes() -> None:
    alerts = run(emergency(5))
    ids = {a.alert_id for a in alerts}
    assert len(ids) == 1
    sequence = statuses(alerts, next(iter(ids)))
    assert sequence[0] == "open"
    assert sequence[-1] == "closed"
    assert set(sequence[1:-1]) <= {"updated"}
    assert "updated" in sequence
    assert sequence.count("open") == 1 and sequence.count("closed") == 1
    assert all(a.t_start == alerts[0].t_start for a in alerts)
    assert [a.t_updated for a in alerts] == sorted(a.t_updated for a in alerts)


def test_every_alert_validates_against_the_schema_and_explains_itself() -> None:
    flights = [
        emergency(5),
        fly(descent_profile(25000, -6000, 140), duration_s=300, spacing_s=5),
        fly(orbit_profile(orbit_s=360), duration_s=360, spacing_s=5),
        fly_approach("go_around", 5),
    ]
    kinds = set()
    for events in flights:
        for alert in run(events):
            assert alert_violations(alert.to_dict()) == []
            assert alert.reason.endswith(".")
            assert ". " not in alert.reason  # one sentence
            assert any(ch.isdigit() for ch in alert.reason)  # it names the numbers
            kinds.add(alert.kind)
    assert kinds == {"emergency_squawk", "rapid_descent", "holding", "go_around"}


def test_the_alert_carries_the_latest_known_callsign() -> None:
    events = emergency(5, until_s=None)
    events = [replace(e, callsign="OLD111" if i < 30 else None) for i, e in enumerate(events)]
    events[40] = replace(events[40], callsign="NEW222")
    (alert,) = latest(run(events)).values()
    assert alert.callsign == "NEW222"


# ---- bounded memory and forgetting ------------------------------------------------------------


@pytest.mark.parametrize(("spacing", "minutes"), [(1, 20), (5, 20), (60, 30)])
def test_history_is_trimmed_by_time_and_capped_in_length(spacing: int, minutes: int) -> None:
    engine = DetectorEngine()
    events = fly(cruise_profile(), duration_s=minutes * 60, spacing_s=spacing)
    feed(engine, events)
    kept = engine.history(ICAO24)
    assert len(kept) <= HISTORY_MAX_REPORTS
    assert kept[-1].t_position - kept[0].t_position <= timedelta(seconds=HISTORY_MAX_AGE_S)
    assert kept[-1] == events[-1]
    if spacing == 60:
        assert len(kept) >= 10  # time trimming, not the cap, decides here


def test_an_aircraft_not_seen_for_six_minutes_is_forgotten_and_its_alerts_closed() -> None:
    engine = make_engine()
    events = emergency(5, until_s=None)[:60]
    emitted = feed(engine, events)
    assert engine.tracked_aircraft == 1
    last = events[-1].t_position

    assert engine.expire(last + timedelta(seconds=FORGET_AFTER_S - 1)) == []
    assert engine.tracked_aircraft == 1

    closed = engine.expire(last + timedelta(seconds=FORGET_AFTER_S))
    assert [a.status for a in closed] == ["closed"]
    assert closed[0].alert_id == latest(emitted).popitem()[0]
    assert closed[0].t_closed is not None
    assert engine.tracked_aircraft == 0
    assert engine.history(ICAO24) == ()


def test_an_aircraft_that_reappears_after_being_forgotten_starts_fresh() -> None:
    engine = make_engine()
    feed(engine, fly(cruise_profile(), duration_s=100, spacing_s=5))
    engine.expire(T0 + timedelta(seconds=100 + FORGET_AFTER_S))
    later = fly(cruise_profile(), duration_s=100, spacing_s=5, t0=T0 + timedelta(hours=1))
    assert feed(engine, later) == []
    assert engine.tracked_aircraft == 1


# ---- the airport grid -----------------------------------------------------------------------


def airport(ident: str, lat: float, lon: float) -> Airport:
    return Airport(ident, ident, lat, lon, 100, ())


def test_the_grid_finds_airports_in_the_cell_and_its_eight_neighbours() -> None:
    index = AirportIndex(
        [
            airport("SAME", 30.5, -97.5),
            airport("NORTH", 31.5, -97.5),
            airport("SOUTHWEST", 29.5, -98.5),
            airport("EAST", 30.5, -96.5),
        ]
    )
    found = {a.ident for a in index.near(30.4, -97.6)}
    assert found == {"SAME", "NORTH", "SOUTHWEST", "EAST"}


def test_an_aircraft_at_a_cell_edge_still_sees_the_airport_across_the_line() -> None:
    index = AirportIndex([airport("ACROSS", 31.001, -97.0)])
    assert [a.ident for a in index.near(30.999, -97.0)] == ["ACROSS"]


def test_airports_two_cells_away_are_not_candidates() -> None:
    index = AirportIndex([airport("FAR", 32.5, -97.5), airport("WEST", 30.5, -99.5)])
    assert index.near(30.5, -97.5) == []


def test_a_lookup_touches_only_a_handful_of_airports_not_all_of_them() -> None:
    world = [
        airport(f"A{lat}_{lon}", lat + 0.5, lon + 0.5)
        for lat in range(-60, 70, 2)
        for lon in range(-180, 180, 2)
    ]
    index = AirportIndex(world)
    assert len(world) > 10000
    assert len(index.near(30.2, -97.4)) <= 9
    assert len(index.near(30.2, -97.4)) >= 1


def test_the_grid_handles_negative_coordinates_and_the_date_line() -> None:
    index = AirportIndex([airport("FIJI", -17.5, 179.5), airport("FIJI2", -17.5, -179.5)])
    assert {a.ident for a in index.near(-17.4, 179.9)} == {"FIJI", "FIJI2"}  # wraps at 180
