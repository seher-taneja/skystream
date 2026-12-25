"""The alert record the detectors produce. The JSON Schema (alert.v1.json) is the contract."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from skystream_ingest.timestamps import format_utc

AlertKind = Literal["emergency_squawk", "rapid_descent", "go_around", "holding"]
Severity = Literal["high", "medium", "low"]
Status = Literal["open", "updated", "closed"]

SEVERITY: dict[AlertKind, Severity] = {
    "emergency_squawk": "high",
    "rapid_descent": "high",
    "go_around": "medium",
    "holding": "low",
}


def make_alert_id(kind: AlertKind, icao24: str, t_start: datetime) -> str:
    """Stable ID from aircraft, alert type and start time, e.g. go_around.a1b2c3.20261224T120302Z.

    The same reports always give the same ID, so reprocessing after a restart updates the
    existing alert instead of creating a second one.
    """
    return f"{kind}.{icao24}.{t_start:%Y%m%dT%H%M%SZ}"


@dataclass(frozen=True, slots=True)
class Alert:
    alert_id: str
    kind: AlertKind
    severity: Severity
    status: Status
    icao24: str
    callsign: str | None
    t_start: datetime
    t_updated: datetime
    t_closed: datetime | None
    lat: float | None
    lon: float | None
    reason: str  # one sentence saying exactly why the alert fired

    def to_dict(self) -> dict[str, Any]:
        """JSON-ready dict in schema order (alert.v1)."""
        return {
            "schema_version": 1,
            "alert_id": self.alert_id,
            "kind": self.kind,
            "severity": self.severity,
            "status": self.status,
            "icao24": self.icao24,
            "callsign": self.callsign,
            "t_start": format_utc(self.t_start),
            "t_updated": format_utc(self.t_updated),
            "t_closed": None if self.t_closed is None else format_utc(self.t_closed),
            "lat": self.lat,
            "lon": self.lon,
            "reason": self.reason,
        }
