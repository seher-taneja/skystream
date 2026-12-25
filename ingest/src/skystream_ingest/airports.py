"""Airports and runway ends, and the 1-degree grid used to find airports near an aircraft."""

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RunwayEnd:
    """One landing direction of a runway: where its threshold is and which way it points."""

    ident: str  # e.g. "09"
    lat: float
    lon: float
    heading_deg: float  # direction of landing on this end, degrees true


@dataclass(frozen=True, slots=True)
class Airport:
    ident: str  # e.g. "KAUS"
    name: str
    lat: float
    lon: float
    elevation_ft: int
    runway_ends: tuple[RunwayEnd, ...]


class AirportIndex:
    """Dictionary from 1-degree cell to the airports in it. `near` checks a cell and its 8
    neighbours, so a lookup touches a handful of airports instead of all ~4,000."""

    def __init__(self, airports: Iterable[Airport]) -> None:
        self._airports = tuple(airports)

    def near(self, lat: float, lon: float) -> list[Airport]:
        """Airports in the aircraft's cell or one of the 8 around it (not yet distance-filtered)."""
        raise NotImplementedError("Milestone 5b")
