"""Loads the OurAirports files into the airports and runways tables, for the airport boards.

    python -m skystream_ingest.airports_db airports.csv runways.csv

Safe to run again: existing rows are updated. Kept: open large, medium and small airports with a
position (the same types the detectors use), and their runways.
"""

import argparse
import asyncio
import csv
import logging
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from skystream_ingest.airports import AIRPORT_TYPES, parse_float
from skystream_ingest.db_writer import WriterSettings

log = logging.getLogger("skystream.airports_db")

Row = tuple[Any, ...]

AIRPORTS_SQL = """
INSERT INTO airports
  (ident, iata_code, name, type, lat, lon, elevation_ft, iso_country, municipality)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (ident) DO UPDATE SET
  iata_code = EXCLUDED.iata_code, name = EXCLUDED.name, type = EXCLUDED.type,
  lat = EXCLUDED.lat, lon = EXCLUDED.lon, elevation_ft = EXCLUDED.elevation_ft,
  iso_country = EXCLUDED.iso_country, municipality = EXCLUDED.municipality
"""
RUNWAYS_SQL = """
INSERT INTO runways
  (airport_ident, length_ft, width_ft, surface, closed,
   le_ident, le_lat, le_lon, le_elevation_ft, le_heading_deg,
   he_ident, he_lat, he_lon, he_elevation_ft, he_heading_deg)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
ON CONFLICT (airport_ident, le_ident, he_ident) DO UPDATE SET
  length_ft = EXCLUDED.length_ft, width_ft = EXCLUDED.width_ft, surface = EXCLUDED.surface,
  closed = EXCLUDED.closed
"""


def _whole(text: str) -> int | None:
    value = parse_float(text)
    return None if value is None else round(value)


def airport_rows(path: Path) -> list[Row]:
    rows: list[Row] = []
    with path.open(newline="", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            lat, lon = parse_float(r.get("latitude_deg", "")), parse_float(r["longitude_deg"])
            if r.get("type") not in AIRPORT_TYPES or lat is None or lon is None:
                continue
            rows.append(
                (
                    r["ident"],
                    r.get("iata_code") or None,
                    r.get("name") or r["ident"],
                    r["type"],
                    lat,
                    lon,
                    _whole(r.get("elevation_ft", "")),
                    r.get("iso_country") or None,
                    r.get("municipality") or None,
                )
            )
    return rows


def runway_rows(path: Path, idents: set[str]) -> list[Row]:
    rows: list[Row] = []
    with path.open(newline="", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            if r.get("airport_ident") not in idents:
                continue
            ends: list[Any] = []
            for side in ("le", "he"):
                ends += [
                    r.get(f"{side}_ident") or "",  # not NULL: NULLs never conflict, so a second
                    parse_float(r.get(f"{side}_latitude_deg", "")),  # load would duplicate them
                    parse_float(r.get(f"{side}_longitude_deg", "")),
                    _whole(r.get(f"{side}_elevation_ft", "")),
                    parse_float(r.get(f"{side}_heading_degT", "")),
                ]
            rows.append(
                (
                    r["airport_ident"],
                    _whole(r.get("length_ft", "")),
                    _whole(r.get("width_ft", "")),
                    r.get("surface") or None,
                    r.get("closed") == "1",
                    *ends,
                )
            )
    return rows


async def load(airports_csv: Path, runways_csv: Path, env: Mapping[str, str]) -> tuple[int, int]:
    import asyncpg

    airports = airport_rows(airports_csv)
    runways = runway_rows(runways_csv, {row[0] for row in airports})
    settings = WriterSettings.from_env(env)
    connection = await asyncpg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        user=settings.postgres_user,
        password=settings.postgres_password,
        database=settings.postgres_db,
    )
    try:
        async with connection.transaction():
            await connection.executemany(AIRPORTS_SQL, airports)
            await connection.executemany(RUNWAYS_SQL, runways)
    finally:
        await connection.close()
    return len(airports), len(runways)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load OurAirports files into the database.")
    parser.add_argument("airports_csv", type=Path)
    parser.add_argument("runways_csv", type=Path)
    args = parser.parse_args(argv)
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s")
    counts = asyncio.run(load(args.airports_csv, args.runways_csv, os.environ))
    log.info("loaded %d airports and %d runways", *counts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
