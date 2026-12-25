"""Rapid descent: vertical rate below -5,000 fpm, above 10,000 ft, sustained for at least 30 s.

Seher writes this rule herself; these tests are its specification. A report with no vertical rate
or no altitude breaks the run (it is not evidence), and never raises.
"""

from dataclasses import replace
from datetime import timedelta

import pytest

from skystream_ingest.events import PositionEvent
from tests.synthetic import SPACINGS, T0, descent_profile, fly, latest, run


def descent(
    spacing: int,
    *,
    start_alt: int = 25000,
    rate: int = -6000,
    descend_s: int = 140,
    duration_s: int = 400,
) -> list[PositionEvent]:
    profile = descent_profile(start_alt, rate, descend_s)
    return fly(profile, duration_s=duration_s, spacing_s=spacing)


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_sustained_steep_descent_opens_a_high_alert(spacing: int) -> None:
    alerts = run(descent(spacing, duration_s=140))
    (alert,) = latest(alerts).values()
    assert alert.kind == "rapid_descent"
    assert alert.severity == "high"
    assert alert.t_start == T0  # the first report that qualifies
    # only confirmed once 30 s of reports are covered
    assert alert.t_start + timedelta(seconds=30) <= alerts[0].t_updated
    assert alerts[0].status == "open"
    assert "6000" in alert.reason or "6,000" in alert.reason


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_descent_that_is_not_steep_enough_does_nothing(spacing: int) -> None:
    assert run(descent(spacing, rate=-4000, descend_s=200, duration_s=200)) == []
    assert run(descent(spacing, rate=-5000, descend_s=200, duration_s=200)) == []  # not below


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_burst_shorter_than_30_seconds_does_nothing(spacing: int) -> None:
    assert run(descent(spacing, descend_s=20, duration_s=300)) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_steep_descent_below_10000_ft_does_nothing(spacing: int) -> None:
    assert run(descent(spacing, start_alt=9500, descend_s=60, duration_s=120)) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_the_alert_closes_when_the_descent_ends(spacing: int) -> None:
    (alert,) = latest(run(descent(spacing, duration_s=400))).values()
    assert alert.status == "closed"
    assert alert.t_closed is not None
    assert alert.t_closed >= T0 + timedelta(seconds=140)


@pytest.mark.parametrize("spacing", SPACINGS)
def test_missing_vertical_rate_or_altitude_is_not_evidence_and_never_raises(spacing: int) -> None:
    no_rate = [replace(e, vrate_fpm=None) for e in descent(spacing, duration_s=140)]
    no_alt = [replace(e, alt_baro_ft=None) for e in descent(spacing, duration_s=140)]
    assert run(no_rate) == []
    assert run(no_alt) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_steep_vertical_rate_at_constant_altitude_does_nothing(spacing: int) -> None:
    # bad data: the aircraft reports -6,000 fpm but the altitude never changes
    events = [replace(e, alt_baro_ft=39000) for e in descent(spacing, duration_s=140)]
    assert run(events) == []
