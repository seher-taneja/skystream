"""Go-around: within 10 nm of a runway threshold with the aircraft's track within 20 degrees of the
runway direction, gets below 1,000 ft above the airport, then climbs 500 ft or more above its
lowest point without ever reporting on the ground. Severity medium.

Sampled at 1 s and 5 s only: the low point lasts a few seconds, so reports a minute apart can step
over it (a limit of the data, noted in docs/progress.md).
"""

from dataclasses import replace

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
    # a report on the ground first, then the aircraft climbs up the extended centre line
    events = fly_approach("go_around", 5)
    ground = replace(events[0], on_ground=True, alt_baro_ft=500, vrate_fpm=0)
    assert run([ground, *events[1:]]) == []  # the ground report silences the next 5 minutes
