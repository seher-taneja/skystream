import json
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from skystream_ingest.events import ContractError, PositionEvent
from skystream_ingest.schema import SCHEMA_DIR, position_violations
from skystream_ingest.timestamps import format_utc, parse_utc

OPTIONAL_FIELDS = [
    "callsign",
    "position_source",
    "alt_baro_ft",
    "alt_geo_ft",
    "gs_kt",
    "track_deg",
    "vrate_fpm",
    "squawk",
]


def sample(name: str) -> dict[str, Any]:
    path = SCHEMA_DIR / "samples" / "valid" / f"{name}.json"
    data: dict[str, Any] = json.loads(path.read_text())
    return data


def test_timestamp_round_trip_keeps_the_text() -> None:
    for text in ["2026-12-14T18:03:05Z", "2026-12-14T18:03:07.412Z", "2026-12-14T18:03:07.123456Z"]:
        assert format_utc(parse_utc(text)) == text


def test_parse_utc_returns_an_aware_utc_datetime() -> None:
    value = parse_utc("2026-12-14T18:03:05Z")
    assert value == datetime(2026, 12, 14, 18, 3, 5, tzinfo=UTC)
    assert value.utcoffset() is not None


def test_format_utc_converts_other_zones_to_utc() -> None:
    local = datetime(2026, 12, 14, 19, 3, 5, tzinfo=timezone(timedelta(hours=1)))
    assert format_utc(local) == "2026-12-14T18:03:05Z"


def test_format_utc_rejects_naive_datetimes() -> None:
    with pytest.raises(ValueError, match="timezone"):
        format_utc(datetime(2026, 12, 14, 18, 3, 5))


@pytest.mark.parametrize(
    "name",
    [
        "airborne_full",
        "on_ground_minimal",
        "explicit_nulls",
        "receiver_mlat_fractional_seconds",
        "replay_microseconds",
        "lowest_altitude_descending",
        "upper_bounds",
        "lower_bounds",
        "emergency_squawk_7700",
    ],
)
def test_from_dict_then_to_dict_reproduces_the_sample(name: str) -> None:
    data = sample(name)
    expected = {field: None for field in OPTIONAL_FIELDS} | data
    assert PositionEvent.from_dict(data).to_dict() == expected


def test_to_dict_output_passes_the_schema() -> None:
    event = PositionEvent.from_dict(sample("airborne_full"))
    assert position_violations(event.to_dict()) == []


def test_from_dict_fills_typed_fields() -> None:
    event = PositionEvent.from_dict(sample("airborne_full"))
    assert event.icao24 == "a1b2c3"
    assert event.alt_baro_ft == 3200
    assert isinstance(event.alt_baro_ft, int)
    assert event.t_received > event.t_position


def test_from_dict_rejects_an_invalid_event_and_names_the_field() -> None:
    bad = sample("airborne_full") | {"lat": 95.0}
    with pytest.raises(ContractError) as info:
        PositionEvent.from_dict(bad)
    assert [v.field for v in info.value.violations] == ["lat"]


def test_event_is_immutable() -> None:
    event = PositionEvent.from_dict(sample("airborne_full"))
    with pytest.raises(AttributeError):
        event.lat = 0.0  # type: ignore[misc]
