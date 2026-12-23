from datetime import UTC, datetime

from skystream_ingest.opensky import parse_states
from tests.fakes import fixture

RECEIVED = datetime(2026, 12, 14, 18, 3, 7, 412000, tzinfo=UTC)


def parsed() -> tuple[dict[str, dict[str, object]], dict[str, int]]:
    result = parse_states(fixture("states_world.json"), RECEIVED)
    return {e.icao24: e.to_dict() for e in result.events}, dict(result.dropped)


def test_good_rows_become_events_and_bad_rows_are_counted_by_reason() -> None:
    events, dropped = parsed()
    assert sorted(events) == ["123abc", "a1b2c3", "abc123", "abcdef", "dddddd"]
    assert dropped == {"no_position": 1, "malformed_row": 3, "invalid_alt_baro_ft": 1}


def test_the_full_row_is_converted_once_to_aviation_units() -> None:
    event = parsed()[0]["a1b2c3"]
    assert event == {
        "schema_version": 1,
        "icao24": "a1b2c3",
        "callsign": "UAL123",
        "source": "opensky",
        "position_source": "adsb",
        "lat": 30.1945,
        "lon": -97.6699,
        "alt_baro_ft": 3200,
        "alt_geo_ft": 3375,
        "gs_kt": 168.3,
        "track_deg": 176.0,
        "vrate_fpm": -750,
        "on_ground": False,
        "squawk": "4271",
        "t_position": "2026-12-14T18:03:04Z",
        "t_received": "2026-12-14T18:03:07.412Z",
    }


def test_t_position_is_the_report_time_and_t_received_is_arrival_time() -> None:
    events, _ = parsed()
    assert events["abcdef"]["t_position"] == "2026-12-14T18:03:05Z"
    assert events["abcdef"]["t_received"] == "2026-12-14T18:03:07.412Z"


def test_missing_values_become_null_and_empty_callsigns_become_null() -> None:
    event = parsed()[0]["abcdef"]
    assert event["callsign"] is None
    assert event["alt_baro_ft"] is None
    assert event["alt_geo_ft"] is None
    assert event["vrate_fpm"] is None
    assert event["squawk"] is None
    assert event["on_ground"] is True


def test_whitespace_only_callsign_is_null() -> None:
    assert parsed()[0]["123abc"]["callsign"] is None


def test_icao24_is_lowercased_and_track_360_wraps_to_zero() -> None:
    event = parsed()[0]["abc123"]
    assert event["track_deg"] == 0.0


def test_position_source_codes_map_to_names() -> None:
    events, _ = parsed()
    assert events["a1b2c3"]["position_source"] == "adsb"
    assert events["123abc"]["position_source"] == "mlat"
    assert events["dddddd"]["position_source"] == "flarm"
    assert events["dddddd"]["squawk"] == "7700"


def test_null_states_means_no_aircraft_not_an_error() -> None:
    result = parse_states(fixture("states_empty.json"), RECEIVED)
    assert result.events == []
    assert dict(result.dropped) == {}


def test_a_body_without_a_states_list_is_treated_as_empty() -> None:
    assert parse_states({"time": 1}, RECEIVED).events == []


def body_with_callsign(callsign: str | None) -> dict[str, object]:
    """The first good row of the fixture, with its callsign replaced."""
    good = fixture("states_world.json")["states"][0]
    row = list(good)
    row[1] = callsign
    return {"time": 1, "states": [row]}


def test_a_callsign_with_odd_characters_is_discarded_but_the_position_is_kept() -> None:
    result = parse_states(body_with_callsign("AB-12 !"), RECEIVED)
    assert [e.to_dict()["callsign"] for e in result.events] == [None]
    assert dict(result.dropped) == {}
    assert dict(result.corrected) == {"callsign_discarded": 1}


def test_a_callsign_longer_than_eight_characters_is_discarded_too() -> None:
    result = parse_states(body_with_callsign("ABCDEFGHI"), RECEIVED)
    assert len(result.events) == 1
    assert dict(result.corrected) == {"callsign_discarded": 1}


def test_a_good_callsign_is_stripped_upper_cased_and_not_counted_as_corrected() -> None:
    result = parse_states(body_with_callsign(" ual123 "), RECEIVED)
    assert result.events[0].to_dict()["callsign"] == "UAL123"
    assert dict(result.corrected) == {}


def test_empty_callsigns_are_missing_not_corrected() -> None:
    result = parse_states(body_with_callsign("   "), RECEIVED)
    assert result.events[0].to_dict()["callsign"] is None
    assert dict(result.corrected) == {}
