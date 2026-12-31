from datetime import timedelta

from skystream_ingest.airports import AirportIndex
from skystream_ingest.detectors import DetectorEngine
from skystream_ingest.verify_run import compare, expected_alerts
from tests.synthetic import FAKE_AIRPORT, fly_approach


def test_equal_sets_are_ok() -> None:
    result = compare({"a", "b"}, ["b", "a"])
    assert result.ok and result.expected == result.stored == 2


def test_missing_unexpected_and_duplicate_rows_are_all_found() -> None:
    result = compare({"a", "b", "c"}, ["a", "a", "x"])
    assert (result.missing, result.unexpected) == (2, 2)  # b and c; x and the second a
    assert not result.ok


def test_expected_alerts_are_the_ids_an_uninterrupted_detector_raises() -> None:
    engine = DetectorEngine(AirportIndex([FAKE_AIRPORT]))
    events = fly_approach("go_around", 5)
    (alert_id,) = expected_alerts(events, engine)
    assert alert_id.startswith("go_around.")
    assert events[-1].t_position - events[0].t_position > timedelta(seconds=30)  # expiry ran too
