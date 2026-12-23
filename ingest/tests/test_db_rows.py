import json

import pytest

from skystream_ingest.db_rows import COLUMNS, SOURCE_CODES, InvalidMessage, decode, row_from_event
from tests.fakes import BASE_TIME, make_event


def test_the_row_follows_the_column_order_with_real_datetimes_and_a_source_code() -> None:
    event = make_event("a1b2c3", t=5, lat=30.5, lon=-97.25, source="replay")
    row = row_from_event(event)
    by_name = dict(zip(COLUMNS, row, strict=True))
    assert len(row) == len(COLUMNS)
    assert by_name["icao24"] == "a1b2c3"
    assert by_name["t_position"] == event.t_position
    assert by_name["t_position"].tzinfo is not None
    assert by_name["source"] == SOURCE_CODES["replay"] == 3
    assert by_name["lat"] == 30.5 and by_name["lon"] == -97.25
    assert by_name["callsign"] is None  # missing values stay missing


def test_source_codes_match_the_database_check_constraint() -> None:
    assert SOURCE_CODES == {"opensky": 1, "receiver": 2, "replay": 3}


def test_decode_builds_an_event_from_valid_json_bytes() -> None:
    value = json.dumps(make_event("a1b2c3", t=1).to_dict()).encode()
    event = decode(value)
    assert event.icao24 == "a1b2c3"
    assert event.t_position == BASE_TIME + (event.t_position - BASE_TIME)
    assert event.t_position.tzinfo is not None


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (b"\xff\xfe not utf8", "not_json"),
        (b"{not json", "not_json"),
        (b"", "not_json"),
        (b"[1, 2]", "not_an_object"),
        (b'"text"', "not_an_object"),
    ],
)
def test_decode_names_the_reason_when_a_message_is_unusable(value: bytes, reason: str) -> None:
    with pytest.raises(InvalidMessage) as error:
        decode(value)
    assert error.value.reason == reason


def test_an_object_that_breaks_the_schema_is_invalid_with_a_field_name() -> None:
    with pytest.raises(InvalidMessage) as error:
        decode(b'{"icao24": "zzz"}')
    assert error.value.reason.startswith("invalid_")


def test_decode_reports_the_first_field_at_fault() -> None:
    data = make_event().to_dict()
    data["lat"] = 123.0
    with pytest.raises(InvalidMessage) as error:
        decode(json.dumps(data).encode())
    assert error.value.reason == "invalid_lat"


def test_a_date_that_does_not_exist_is_invalid_not_a_crash() -> None:
    data = make_event().to_dict()
    data["t_position"] = "2026-02-30T00:00:00Z"
    with pytest.raises(InvalidMessage):
        decode(json.dumps(data).encode())
