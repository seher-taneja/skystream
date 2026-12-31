"""Airports and runway ends, the OurAirports loader, and the 1-degree grid used to find the
airports near an aircraft."""

import csv
import math
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

AIRPORT_TYPES = frozenset({"large_airport", "medium_airport", "small_airport"})
# OurAirports writes the surface as free text ("ASP", "CONC", "ASPH-G", "ASP-CON", ...).
PAVED_MARKERS = ("ASP", "CON", "BIT", "PAV", "PEM", "TAR")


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


Cell = tuple[int, int]


def cell_of(lat: float, lon: float) -> Cell:
    """The 1-degree grid cell: (floor(lat), floor(lon)), longitude kept in -180..179."""
    return math.floor(lat), ((math.floor(lon) + 180) % 360) - 180


class AirportIndex:
    """Dictionary from 1-degree cell to the airports in it. `near` checks a cell and its 8
    neighbours, so a lookup touches a handful of airports instead of all of them."""

    def __init__(self, airports: Iterable[Airport]) -> None:
        self._cells: dict[Cell, list[Airport]] = defaultdict(list)
        count = 0
        for airport in airports:
            self._cells[cell_of(airport.lat, airport.lon)].append(airport)
            count += 1
        self._count = count

    def __len__(self) -> int:
        return self._count

    def near(self, lat: float, lon: float) -> list[Airport]:
        """Airports in the aircraft's cell or one of the 8 around it (not distance-filtered)."""
        row, col = cell_of(lat, lon)
        found: list[Airport] = []
        for d_row in (-1, 0, 1):
            for d_col in (-1, 0, 1):
                neighbour = (row + d_row, ((col + d_col + 180) % 360) - 180)
                found.extend(self._cells.get(neighbour, ()))
        return found


def parse_float(text: str) -> float | None:
    try:
        return float(text) if text.strip() else None
    except ValueError:
        return None


def _is_paved(surface: str) -> bool:
    surface = surface.upper()
    return any(marker in surface for marker in PAVED_MARKERS)


def _runway_ends(row: dict[str, str]) -> list[RunwayEnd]:
    """The ends of one runway row that have a position and a heading (the others are useless
    for judging an approach)."""
    ends: list[RunwayEnd] = []
    for side in ("le", "he"):
        lat = parse_float(row.get(f"{side}_latitude_deg", ""))
        lon = parse_float(row.get(f"{side}_longitude_deg", ""))
        heading = parse_float(row.get(f"{side}_heading_degT", ""))
        if lat is None or lon is None or heading is None:
            continue
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            continue
        ends.append(RunwayEnd(row.get(f"{side}_ident", ""), lat, lon, heading % 360))
    return ends


def load_airports(airports_csv: Path, runways_csv: Path) -> list[Airport]:
    """Airports worth checking for go-arounds, from the OurAirports CSV files.

    Kept: type large/medium/small airport, with a position and an elevation, and at least one
    open paved runway end that has a position and a heading. Heliports, closed airfields and
    seaplane bases are dropped. Rows that cannot be read are skipped.
    """
    with airports_csv.open(newline="", encoding="utf-8") as handle:
        candidates: dict[str, tuple[str, float, float, int]] = {}
        for row in csv.DictReader(handle):
            lat, lon = (
                parse_float(row.get("latitude_deg", "")),
                parse_float(row.get("longitude_deg", "")),
            )
            elevation = parse_float(row.get("elevation_ft", ""))
            if row.get("type") not in AIRPORT_TYPES or None in (lat, lon, elevation):
                continue
            assert lat is not None and lon is not None and elevation is not None
            candidates[row["ident"]] = (row.get("name", ""), lat, lon, round(elevation))

    ends: dict[str, list[RunwayEnd]] = defaultdict(list)
    with runways_csv.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            ident = row.get("airport_ident", "")
            if ident not in candidates or row.get("closed") == "1":
                continue
            if not _is_paved(row.get("surface", "")):
                continue
            ends[ident].extend(_runway_ends(row))

    return [
        Airport(ident, name, lat, lon, elevation, tuple(runway_ends))
        for ident, runway_ends in ends.items()
        if runway_ends
        for name, lat, lon, elevation in [candidates[ident]]
    ]
