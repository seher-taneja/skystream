"""The alert record the detectors produce. The JSON Schema (alert.v1.json) is the contract."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, Self, cast

from skystream_ingest.events import PositionEvent
from skystream_ingest.timestamps import format_utc, parse_utc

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

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        """Build an alert from an already schema-validated dict (see alert_writer.decode_alert)."""
        closed = data.get("t_closed")
        return cls(
            alert_id=data["alert_id"],
            kind=cast(AlertKind, data["kind"]),
            severity=cast(Severity, data["severity"]),
            status=cast(Status, data["status"]),
            icao24=data["icao24"],
            callsign=data.get("callsign"),
            t_start=parse_utc(data["t_start"]),
            t_updated=parse_utc(data["t_updated"]),
            t_closed=None if closed is None else parse_utc(closed),
            lat=None if data.get("lat") is None else float(data["lat"]),
            lon=None if data.get("lon") is None else float(data["lon"]),
            reason=data["reason"],
        )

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


class AlertSlot:
    """The lifecycle of one rule's alert on one aircraft: open, updated (many times), closed.

    A rule owns one slot per aircraft. `open` fixes the alert ID (from aircraft, kind and start
    time) and the reason; later calls reuse them, so an ongoing event is always one alert.
    """

    __slots__ = ("_alert_id", "_icao24", "_kind", "_lat", "_lon", "_reason", "_t_start")

    def __init__(self, kind: AlertKind, icao24: str) -> None:
        self._kind = kind
        self._icao24 = icao24
        self._alert_id: str | None = None
        self._t_start: datetime | None = None
        self._reason = ""
        self._lat: float | None = None
        self._lon: float | None = None

    @property
    def is_open(self) -> bool:
        return self._alert_id is not None

    def open(
        self, event: PositionEvent, *, t_start: datetime, reason: str, callsign: str | None
    ) -> Alert:
        assert not self.is_open, "alert already open"
        self._alert_id = make_alert_id(self._kind, self._icao24, t_start)
        self._t_start = t_start
        self._reason = reason
        return self._emit("open", event.t_position, None, event, callsign)

    def update(self, event: PositionEvent, callsign: str | None) -> Alert:
        assert self.is_open, "no open alert"
        return self._emit("updated", event.t_position, None, event, callsign)

    def close(
        self, when: datetime, callsign: str | None, event: PositionEvent | None = None
    ) -> Alert:
        """Close the alert at `when` (the closing report's time, or the clock for a timeout)."""
        assert self.is_open, "no open alert"
        alert = self._emit("closed", when, when, event, callsign)
        self._alert_id = None
        self._t_start = None
        return alert

    def _emit(
        self,
        status: Status,
        t_updated: datetime,
        t_closed: datetime | None,
        event: PositionEvent | None,
        callsign: str | None,
    ) -> Alert:
        assert self._alert_id is not None and self._t_start is not None
        if event is not None:
            self._lat, self._lon = event.lat, event.lon
        return Alert(
            alert_id=self._alert_id,
            kind=self._kind,
            severity=SEVERITY[self._kind],
            status=status,
            icao24=self._icao24,
            callsign=callsign,
            t_start=self._t_start,
            t_updated=t_updated,
            t_closed=t_closed,
            lat=self._lat,
            lon=self._lon,
            reason=self._reason,
        )
