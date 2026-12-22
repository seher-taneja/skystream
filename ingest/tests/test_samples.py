"""Every sample event validates, or fails, exactly as its file name says."""

import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

from skystream_ingest.schema import (
    SCHEMA_DIR,
    alert_violations,
    position_violations,
)

SAMPLES = SCHEMA_DIR / "samples"

# invalid sample name -> the field(s) that must be reported. The name says why it is invalid.
INVALID_POSITION: dict[str, set[str]] = {
    "alt_baro_ft_above_60000": {"alt_baro_ft"},
    "alt_baro_ft_is_string": {"alt_baro_ft"},
    "callsign_lowercase": {"callsign"},
    "gs_kt_negative": {"gs_kt"},
    "icao24_too_short": {"icao24"},
    "icao24_uppercase": {"icao24"},
    "lat_out_of_range": {"lat"},
    "lon_out_of_range": {"lon"},
    "missing_icao24": {"icao24"},
    "missing_t_received": {"t_received"},
    "on_ground_is_string": {"on_ground"},
    "schema_version_2": {"schema_version"},
    "source_unknown": {"source"},
    "squawk_not_octal": {"squawk"},
    "t_position_bad_month": {"t_position"},
    "t_position_date_only": {"t_position"},
    "t_position_feb_30": {"t_position"},
    "t_position_offset_not_z": {"t_position"},
    "track_deg_360": {"track_deg"},
    "unknown_extra_field": {"alt_ft"},
}

INVALID_ALERT: dict[str, set[str]] = {
    "kind_unknown": {"kind"},
    "missing_reason": {"reason"},
    "severity_unknown": {"severity"},
}


def load(path: Path) -> Any:
    return json.loads(path.read_text())


def files(folder: str) -> list[Path]:
    return sorted((SAMPLES / folder).glob("*.json"))


@pytest.mark.parametrize("name", ["position.v1.json", "alert.v1.json"])
def test_schema_files_are_valid_json_schema(name: str) -> None:
    Draft202012Validator.check_schema(load(SCHEMA_DIR / name))


def test_there_are_enough_samples() -> None:
    assert len(files("valid")) >= 8
    assert len(files("invalid")) >= 8


@pytest.mark.parametrize("path", files("valid"), ids=lambda p: p.stem)
def test_valid_position_sample_passes(path: Path) -> None:
    assert position_violations(load(path)) == []


@pytest.mark.parametrize("path", files("invalid"), ids=lambda p: p.stem)
def test_invalid_position_sample_fails_for_the_reason_in_its_name(path: Path) -> None:
    found = {v.field for v in position_violations(load(path))}
    assert found == INVALID_POSITION[path.stem]


def test_every_invalid_position_sample_has_an_expectation_and_vice_versa() -> None:
    assert {p.stem for p in files("invalid")} == set(INVALID_POSITION)


@pytest.mark.parametrize("path", files("alert_valid"), ids=lambda p: p.stem)
def test_valid_alert_sample_passes(path: Path) -> None:
    assert alert_violations(load(path)) == []


@pytest.mark.parametrize("path", files("alert_invalid"), ids=lambda p: p.stem)
def test_invalid_alert_sample_fails_for_the_reason_in_its_name(path: Path) -> None:
    found = {v.field for v in alert_violations(load(path))}
    assert found == INVALID_ALERT[path.stem]


def test_every_invalid_alert_sample_has_an_expectation_and_vice_versa() -> None:
    assert {p.stem for p in files("alert_invalid")} == set(INVALID_ALERT)


def test_non_object_is_rejected() -> None:
    assert [v.field for v in position_violations([1, 2, 3])] == ["$"]
