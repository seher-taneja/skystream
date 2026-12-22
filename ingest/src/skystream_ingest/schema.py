"""Validation of events against the JSON Schema files in schemas/ (the shared contract).

The schema files are the contract. Python and, later, Java both validate the same sample files
against them. Violations name the field at fault, so tests and logs can say what was wrong.
"""

import json
import os
from collections.abc import Iterable
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from skystream_ingest.timestamps import parse_utc


def _find_schema_dir() -> Path:
    override = os.environ.get("SKYSTREAM_SCHEMA_DIR")
    if override:
        return Path(override)
    # ingest/src/skystream_ingest/schema.py -> repository root / schemas.
    # Packaging the schemas into the server image is a later task (deployment milestone).
    return Path(__file__).resolve().parents[3] / "schemas"


SCHEMA_DIR = _find_schema_dir()

POSITION_TIMESTAMPS = ("t_position", "t_received")
ALERT_TIMESTAMPS = ("t_start", "t_updated", "t_closed")


@dataclass(frozen=True)
class Violation:
    field: str
    message: str


@cache
def _schema(name: str) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads((SCHEMA_DIR / name).read_text())
    return loaded


@cache
def _validator(name: str) -> Draft202012Validator:
    return Draft202012Validator(_schema(name))


def _from_error(error: ValidationError, known: set[str]) -> list[Violation]:
    """Turn one jsonschema error into violations that each name a field."""
    instance = error.instance
    if error.validator == "required" and isinstance(instance, dict):
        return [
            Violation(name, f"{name}: required field is missing")
            for name in error.validator_value
            if name not in instance
        ]
    if error.validator == "additionalProperties" and isinstance(instance, dict):
        return [Violation(name, f"{name}: unknown field") for name in sorted(set(instance) - known)]
    if error.path:
        field = str(error.path[0])
        return [Violation(field, f"{field}: {error.message}")]
    return [Violation("$", error.message)]


def _violations(name: str, data: object, timestamp_fields: Iterable[str]) -> list[Violation]:
    if not isinstance(data, dict):
        return [Violation("$", "event must be a JSON object")]
    known = set(_schema(name)["properties"])
    errors = sorted(_validator(name).iter_errors(data), key=lambda e: [str(p) for p in e.path])
    found = [v for error in errors for v in _from_error(error, known)]
    # The pattern cannot know that 30 February does not exist; parsing can.
    already_bad = {v.field for v in found}
    for field in timestamp_fields:
        value = data.get(field)
        if isinstance(value, str) and field not in already_bad:
            try:
                parse_utc(value)
            except ValueError:
                found.append(Violation(field, f"{field}: not a real date and time: {value!r}"))
    return found


def position_violations(data: object) -> list[Violation]:
    """All problems with a position event; an empty list means it is valid."""
    return _violations("position.v1.json", data, POSITION_TIMESTAMPS)


def alert_violations(data: object) -> list[Violation]:
    """All problems with an alert event; an empty list means it is valid."""
    return _violations("alert.v1.json", data, ALERT_TIMESTAMPS)
