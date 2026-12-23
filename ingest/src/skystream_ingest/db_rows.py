"""Turning Kafka messages into database rows. Pure functions, no I/O."""

import json
from typing import Any

from skystream_ingest.events import ContractError, PositionEvent

# Column order of the COPY and the INSERT; names match db/migrations/..._positions.sql.
COLUMNS = (
    "t_position",
    "icao24",
    "callsign",
    "lat",
    "lon",
    "alt_baro_ft",
    "alt_geo_ft",
    "gs_kt",
    "track_deg",
    "vrate_fpm",
    "on_ground",
    "squawk",
    "source",
    "t_received",
)

# positions.source is a smallint with a CHECK constraint (ADR-007).
SOURCE_CODES = {"opensky": 1, "receiver": 2, "replay": 3}

Row = tuple[Any, ...]


class InvalidMessage(Exception):
    """A Kafka message that cannot become a row. `reason` is a short, countable label."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


def decode(value: bytes) -> PositionEvent:
    """Parse and validate one message value against the position schema."""
    try:
        data = json.loads(value)
    except ValueError:  # includes bad UTF-8 and empty input
        raise InvalidMessage("not_json") from None
    if not isinstance(data, dict):
        raise InvalidMessage("not_an_object")
    try:
        return PositionEvent.from_dict(data)
    except ContractError as error:
        raise InvalidMessage(f"invalid_{error.violations[0].field}") from None
    except ValueError, TypeError:
        raise InvalidMessage("invalid_value") from None


def row_from_event(event: PositionEvent) -> Row:
    return (
        event.t_position,
        event.icao24,
        event.callsign,
        event.lat,
        event.lon,
        event.alt_baro_ft,
        event.alt_geo_ft,
        event.gs_kt,
        event.track_deg,
        event.vrate_fpm,
        event.on_ground,
        event.squawk,
        SOURCE_CODES[event.source],
        event.t_received,
    )
