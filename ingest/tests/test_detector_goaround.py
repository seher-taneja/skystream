"""Go-around: within 10 nm of a runway threshold with the aircraft's track within 20 degrees of the
runway direction, gets below 1,000 ft above the airport, then climbs 500 ft or more above its
lowest point without ever reporting on the ground. Severity medium.

Sampled at 1 s and 5 s only: the low point lasts a few seconds, so reports a minute apart can step
over it (a limit of the data, noted in docs/progress.md).
"""

from dataclasses import replace
from datetime import timedelta

import pytest

from tests.synthetic import FAKE_AIRPORT, T0, fly_approach, latest, run

GO_AROUND_SPACINGS = (1, 5)


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_the_full_sequence_opens_a_medium_alert_at_the_lowest_point(spacing: int) -> None:
    events = fly_approach("go_around", spacing)
    alerts = run(events)
    (alert,) = latest(alerts).values()
    assert alert.kind == "go_around"
    assert alert.severity == "medium"
    lowest = min(events, key=lambda e: e.alt_baro_ft or 10**6)
    assert alert.t_start == lowest.t_position
    assert FAKE_AIRPORT.ident in alert.reason
    assert "09" in alert.reason  # the runway end
    assert alerts[0].status == "open"
    assert alerts[0].t_updated > alert.t_start  # confirmed by the climb, after the low point
    assert alert.lat is not None and alert.lon is not None


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_a_normal_landing_does_nothing(spacing: int) -> None:
    assert run(fly_approach("landing", spacing)) == []


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_flying_the_runway_heading_is_required(spacing: int) -> None:
    events = fly_approach("go_around", spacing, track_offset_deg=35.0)
    assert run(events) == []


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_a_heading_within_20_degrees_still_counts(spacing: int) -> None:
    events = fly_approach("go_around", spacing, track_offset_deg=15.0)
    assert len(latest(run(events))) == 1


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_a_pass_that_stays_above_1000_ft_does_nothing(spacing: int) -> None:
    assert run(fly_approach("overflight", spacing)) == []


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_a_climb_of_less_than_500_ft_does_nothing(spacing: int) -> None:
    assert run(fly_approach("go_around", spacing, climb_ft=300)) == []


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_touching_the_ground_in_between_means_not_a_go_around(spacing: int) -> None:
    events = fly_approach("go_around", spacing, touch_and_go=True)
    assert any(e.on_ground for e in events)
    assert run(events) == []


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_without_any_airports_nothing_can_be_a_go_around(spacing: int) -> None:
    assert run(fly_approach("go_around", spacing), airports=()) == []


def test_the_alert_is_still_open_while_the_aircraft_climbs_away() -> None:
    (alert,) = latest(run(fly_approach("go_around", 5))).values()
    assert alert.status in ("open", "updated")
    assert alert.t_start >= T0


def test_a_take_off_climb_out_is_not_a_go_around() -> None:
    # on the ground on the runway, then straight up the extended centre line
    events = fly_approach("go_around", 5)
    ground = replace(events[0], on_ground=True, alt_baro_ft=500, vrate_fpm=0)
    assert run([ground, *events[1:]]) == []  # the ground report silences the next 5 minutes


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_a_path_without_a_reported_descent_is_not_a_go_around(spacing: int) -> None:
    # the same path, but the aircraft is never reported descending: a departure, not an approach
    events = [
        replace(e, vrate_fpm=abs(e.vrate_fpm or 0)) for e in fly_approach("go_around", spacing)
    ]
    assert run(events) == []


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_a_pass_that_never_gets_closer_to_the_runway_is_not_an_approach(spacing: int) -> None:
    # dips below 1,000 ft and climbs, but only on the last mile: it did not close in on the runway
    events = [e for e in fly_approach("go_around", spacing)]
    start = next(
        i
        for i, e in enumerate(events)
        if e.alt_baro_ft is not None and e.alt_baro_ft < FAKE_AIRPORT.elevation_ft + 1000
    )
    assert start > 0  # the early part of the path is above 1,000 ft
    late = events[start:]
    flat = [replace(e, lat=late[0].lat, lon=late[0].lon) for e in late]
    assert run(flat) == []


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_the_alert_closes_three_minutes_after_it_opened(spacing: int) -> None:
    events = fly_approach("go_around", spacing)
    last = events[-1]
    extra = [
        replace(
            last,
            t_position=last.t_position + timedelta(seconds=s),
            t_received=last.t_received + timedelta(seconds=s),
        )
        for s in range(spacing, 301, spacing)
    ]
    (alert,) = latest(run(events + extra)).values()
    assert alert.status == "closed"


@pytest.mark.parametrize("spacing", GO_AROUND_SPACINGS)
def test_an_impossible_altitude_jump_is_bad_data_not_a_go_around(spacing: int) -> None:
    # after the low point the altitude reads 33,500 ft: no aircraft climbs that fast
    events = fly_approach("go_around", spacing)
    lowest = min(events, key=lambda e: e.alt_baro_ft or 10**6)
    broken = [
        replace(e, alt_baro_ft=33500, vrate_fpm=None) if e.t_position > lowest.t_position else e
        for e in events
    ]
    assert run(broken) == []
