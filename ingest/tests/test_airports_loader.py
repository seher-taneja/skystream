"""The OurAirports loader, on a small sample with every kind of awkward row."""

from pathlib import Path

import pytest

from skystream_ingest.airports import Airport, load_airports

FIXTURES = Path(__file__).parent / "fixtures"
AIRPORTS = FIXTURES / "ourairports_airports_sample.csv"
RUNWAYS = FIXTURES / "ourairports_runways_sample.csv"


@pytest.fixture(scope="module")
def loaded() -> dict[str, Airport]:
    return {airport.ident: airport for airport in load_airports(AIRPORTS, RUNWAYS)}


def test_only_airports_with_a_usable_paved_runway_end_are_kept(loaded: dict[str, Airport]) -> None:
    assert sorted(loaded) == ["KGOOD", "KHALF", "KSMAL"]


def test_heliports_closed_fields_and_seaplane_bases_are_dropped(loaded: dict[str, Airport]) -> None:
    for ident in ("KHELI", "KCLOS", "KSEAP"):
        assert ident not in loaded


def test_airports_without_elevation_or_position_are_dropped(loaded: dict[str, Airport]) -> None:
    assert "KNOEL" not in loaded
    assert "KNOPS" not in loaded


def test_grass_and_closed_runways_do_not_count(loaded: dict[str, Airport]) -> None:
    assert "KGRAS" not in loaded
    good = loaded["KGOOD"]
    assert [end.ident for end in good.runway_ends] == ["17", "35"]  # the turf 08/26 is left out
    half = loaded["KHALF"]
    assert [end.ident for end in half.runway_ends] == ["18"]  # the closed 09/27 is left out


def test_an_end_without_a_position_is_dropped_but_the_other_end_stays(
    loaded: dict[str, Airport],
) -> None:
    assert [end.ident for end in loaded["KHALF"].runway_ends] == ["18"]


def test_values_are_converted_and_headings_normalised(loaded: dict[str, Airport]) -> None:
    good = loaded["KGOOD"]
    assert (good.lat, good.lon, good.elevation_ft) == (30.5, -97.5, 600)
    north_end = good.runway_ends[0]
    assert (north_end.lat, north_end.lon, north_end.heading_deg) == (30.51, -97.5, 170.5)
    assert loaded["KSMAL"].elevation_ft == 1200  # 1200.4 rounded
    assert loaded["KSMAL"].runway_ends[0].heading_deg == 90.0


def test_runways_of_unknown_airports_and_empty_rows_are_ignored(
    loaded: dict[str, Airport],
) -> None:
    assert "XXXXX" not in loaded
    assert len(loaded["KGOOD"].runway_ends) == 2  # the empty row added nothing
