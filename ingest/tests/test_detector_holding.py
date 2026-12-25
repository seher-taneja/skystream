"""Holding: the track turns through a total of 360 degrees or more in one direction within 8
minutes, while staying within 10 nm of one point, above 3,000 ft. Severity low.

"In one direction" matters: a weaving flight path (right 200 degrees, then left 200) adds up to
400 degrees of movement but never turns a full circle.
"""

from dataclasses import replace

import pytest

from tests.synthetic import SPACINGS, T0, big_box_profile, fly, latest, orbit_profile, run


@pytest.mark.parametrize("spacing", SPACINGS)
def test_two_full_circles_open_a_low_severity_alert(spacing: int) -> None:
    alerts = run(fly(orbit_profile(orbit_s=360), duration_s=360, spacing_s=spacing))
    (alert,) = latest(alerts).values()
    assert alert.kind == "holding"
    assert alert.severity == "low"
    assert alerts[0].status == "open"
    assert T0 <= alert.t_start <= alerts[0].t_updated  # starts when the turning started
    assert "360" in alert.reason


@pytest.mark.parametrize("spacing", SPACINGS)
def test_the_alert_closes_when_the_turning_stops(spacing: int) -> None:
    profile = orbit_profile(orbit_s=360, final_track_deg=90.0)
    events = fly(profile, duration_s=1200, spacing_s=spacing)
    (alert,) = latest(run(events)).values()
    assert alert.status == "closed"


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_single_half_turn_does_nothing(spacing: int) -> None:
    profile = orbit_profile(rate_dps=2.0, orbit_s=90, final_track_deg=180.0)
    assert run(fly(profile, duration_s=600, spacing_s=spacing)) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_weaving_path_is_not_a_hold(spacing: int) -> None:
    # right 200 degrees (100 s), then left 200 degrees (100 s): 400 degrees of movement, net 0
    profile = orbit_profile(rate_dps=2.0, orbit_s=200, reverse_after_s=100, final_track_deg=0.0)
    assert run(fly(profile, duration_s=600, spacing_s=spacing)) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_circling_below_3000_ft_is_not_a_hold(spacing: int) -> None:
    profile = orbit_profile(alt_ft=2500, orbit_s=360)
    assert run(fly(profile, duration_s=360, spacing_s=spacing)) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_turning_a_full_circle_over_more_than_10_nm_is_not_a_hold(spacing: int) -> None:
    # four 90-degree corners in 400 s, but the corners are about 17 nm apart
    assert run(fly(big_box_profile(), duration_s=450, spacing_s=spacing)) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_reports_without_a_track_are_skipped_without_a_crash(spacing: int) -> None:
    events = fly(orbit_profile(orbit_s=360), duration_s=360, spacing_s=spacing)
    assert run([replace(e, track_deg=None) for e in events]) == []


def test_a_turn_through_north_counts_as_a_small_change() -> None:
    # 359 -> 1 is +2 degrees, not -358: a slow turn across north must still add up
    profile = orbit_profile(rate_dps=2.0, orbit_s=360)
    events = fly(profile, duration_s=360, spacing_s=5)
    assert any(e.track_deg is not None and e.track_deg >= 350 for e in events)
    assert len(latest(run(events))) == 1


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_hold_outside_the_focus_area_is_ignored_for_snapshot_data(spacing: int) -> None:
    events = fly(
        orbit_profile(orbit_s=360), duration_s=720, spacing_s=spacing, start_lat=50.0, start_lon=8.0
    )
    assert run(events) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_hold_outside_the_focus_area_counts_when_it_is_receiver_data(spacing: int) -> None:
    events = fly(
        orbit_profile(orbit_s=360), duration_s=720, spacing_s=spacing, start_lat=50.0, start_lon=8.0
    )
    receiver = [replace(e, source="receiver") for e in events]
    assert len(latest(run(receiver))) == 1
