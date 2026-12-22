"""Typed position event. The JSON Schema is the contract; this is its Python shape."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, Self, cast

from skystream_ingest.schema import Violation, position_violations
from skystream_ingest.timestamps import format_utc, parse_utc

Source = Literal["opensky", "receiver", "replay"]
PositionSource = Literal["adsb", "asterix", "mlat", "flarm"]


class ContractError(ValueError):
    """An event does not follow the schema. .violations lists each field at fault."""

    def __init__(self, violations: list[Violation]) -> None:
        self.violations = violations
        super().__init__("; ".join(v.message for v in violations))


def _int_or_none(value: Any) -> int | None:
    return None if value is None else int(value)


def _float_or_none(value: Any) -> float | None:
    return None if value is None else float(value)


@dataclass(frozen=True, slots=True)
class PositionEvent:
    icao24: str
    source: Source
    lat: float
    lon: float
    on_ground: bool
    t_position: datetime
    t_received: datetime
    callsign: str | None = None
    position_source: PositionSource | None = None
    alt_baro_ft: int | None = None
    alt_geo_ft: int | None = None
    gs_kt: float | None = None
    track_deg: float | None = None
    vrate_fpm: int | None = None
    squawk: str | None = None
    schema_version: int = 1

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        """Validate against the schema, then build the event. Raises ContractError."""
        violations = position_violations(dict(data))
        if violations:
            raise ContractError(violations)
        return cls(
            icao24=data["icao24"],
            source=cast(Source, data["source"]),
            lat=float(data["lat"]),
            lon=float(data["lon"]),
            on_ground=data["on_ground"],
            t_position=parse_utc(data["t_position"]),
            t_received=parse_utc(data["t_received"]),
            callsign=data.get("callsign"),
            position_source=cast("PositionSource | None", data.get("position_source")),
            alt_baro_ft=_int_or_none(data.get("alt_baro_ft")),
            alt_geo_ft=_int_or_none(data.get("alt_geo_ft")),
            gs_kt=_float_or_none(data.get("gs_kt")),
            track_deg=_float_or_none(data.get("track_deg")),
            vrate_fpm=_int_or_none(data.get("vrate_fpm")),
            squawk=data.get("squawk"),
        )

    def to_dict(self) -> dict[str, Any]:
        """JSON-ready dict in schema order. Missing optional values are explicit nulls."""
        return {
            "schema_version": self.schema_version,
            "icao24": self.icao24,
            "callsign": self.callsign,
            "source": self.source,
            "position_source": self.position_source,
            "lat": self.lat,
            "lon": self.lon,
            "alt_baro_ft": self.alt_baro_ft,
            "alt_geo_ft": self.alt_geo_ft,
            "gs_kt": self.gs_kt,
            "track_deg": self.track_deg,
            "vrate_fpm": self.vrate_fpm,
            "on_ground": self.on_ground,
            "squawk": self.squawk,
            "t_position": format_utc(self.t_position),
            "t_received": format_utc(self.t_received),
        }
