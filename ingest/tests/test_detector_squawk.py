"""Emergency squawk: 7500, 7600 or 7700 in two reports in a row opens a high alert; two normal
reports in a row close it. A report with no squawk is unknown: it neither confirms nor clears."""

from dataclasses import replace
from datetime import timedelta

import pytest

from skystream_ingest.events import PositionEvent
from tests.synthetic import SPACINGS, T0, fly, latest, run, squawk_profile, statuses

pytestmark = pytest.mark.xfail(
    raises=NotImplementedError, reason="the detectors are written in Milestone 5b"
)

CODES = ("7500", "7600", "7700")


def flight(spacing: int, code: str = "7700", until_s: int | None = None) -> list[PositionEvent]:
    return fly(squawk_profile(code, 120, until_s), duration_s=900, spacing_s=spacing)


@pytest.mark.parametrize("spacing", SPACINGS)
@pytest.mark.parametrize("code", CODES)
def test_two_reports_in_a_row_open_a_high_severity_alert(spacing: int, code: str) -> None:
    alerts = run(flight(spacing, code))
    (alert,) = latest(alerts).values()
    assert alert.kind == "emergency_squawk"
    assert alert.severity == "high"
    assert alert.icao24 == "a1b2c3"
    assert alert.t_start == T0 + timedelta(seconds=120)  # the first report with the code
    assert code in alert.reason
    first = alerts[0]
    assert first.status == "open"
    assert first.t_updated == T0 + timedelta(seconds=120 + spacing)  # confirmed by the second


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_single_report_with_the_code_does_nothing(spacing: int) -> None:
    events = flight(spacing, "1200")
    events[10] = replace(events[10], squawk="7700")
    assert run(events) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_normal_report_between_two_codes_means_they_are_not_in_a_row(spacing: int) -> None:
    events = flight(spacing, "1200")
    events[10] = replace(events[10], squawk="7700")
    events[12] = replace(events[12], squawk="7700")
    assert run(events) == []


@pytest.mark.parametrize("spacing", SPACINGS)
def test_a_continuing_emergency_updates_one_alert(spacing: int) -> None:
    alerts = run(flight(spacing))
    assert len(latest(alerts)) == 1
    assert {a.status for a in alerts} <= {"open", "updated"}
    updated = [a.t_updated for a in alerts]
    assert updated == sorted(updated)


@pytest.mark.parametrize("spacing", SPACINGS)
def test_two_normal_reports_in_a_row_close_the_alert(spacing: int) -> None:
    alerts = run(flight(spacing, until_s=420))
    (alert,) = latest(alerts).values()
    assert alert.status == "closed"
    # until_s is the first normal report; the second one confirms it
    assert alert.t_closed == T0 + timedelta(seconds=420 + spacing)
    assert statuses(alerts, alert.alert_id)[0] == "open"


@pytest.mark.parametrize("spacing", SPACINGS)
def test_one_normal_report_does_not_close_it(spacing: int) -> None:
    events = flight(spacing, until_s=420)
    cutoff = T0 + timedelta(seconds=420)
    first_normal = next(i for i, e in enumerate(events) if e.t_position >= cutoff)
    (alert,) = latest(run(events[: first_normal + 1])).values()
    assert alert.status != "closed"
    assert alert.t_closed is None


@pytest.mark.parametrize("spacing", SPACINGS)
def test_reports_without_a_squawk_are_unknown_and_change_nothing(spacing: int) -> None:
    events = flight(spacing, "1200")
    # 7700, (unknown), 7700 still counts as two in a row
    events[10] = replace(events[10], squawk="7700")
    events[11] = replace(events[11], squawk=None)
    events[12] = replace(events[12], squawk="7700")
    assert len(latest(run(events))) == 1

    # an open alert is not closed by a stretch of reports with no squawk
    events = flight(spacing)
    start = next(i for i, e in enumerate(events) if e.t_position >= T0 + timedelta(seconds=300))
    blanked = [replace(e, squawk=None) if i >= start else e for i, e in enumerate(events)]
    (alert,) = latest(run(blanked)).values()
    assert alert.status != "closed"
