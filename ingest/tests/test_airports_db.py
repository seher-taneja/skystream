from pathlib import Path

from skystream_ingest.airports_db import airport_rows, runway_rows

FIXTURES = Path(__file__).parent / "fixtures"


def test_airports_keep_only_open_airports_with_a_position() -> None:
    rows = {row[0]: row for row in airport_rows(FIXTURES / "ourairports_airports_sample.csv")}
    assert "KGOOD" in rows and "KHELI" not in rows and "KCLOS" not in rows and "KNOPS" not in rows
    assert rows["KGOOD"][2:7] == ("Good Regional", "medium_airport", 30.5, -97.5, 600)
    assert rows["KNOEL"][6] is None  # no elevation: kept, the board then assumes sea level


def test_runways_only_of_kept_airports_and_never_a_null_name() -> None:
    rows = runway_rows(FIXTURES / "ourairports_runways_sample.csv", {"KGOOD", "KHALF"})
    assert {row[0] for row in rows} == {"KGOOD", "KHALF"}
    assert all(row[5] is not None and row[10] is not None for row in rows)
