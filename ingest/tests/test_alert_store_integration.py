"""The alert upsert rule, against a real TimescaleDB. Skipped unless POSTGRES_* is set.

Locally, with the compose stack up (`make up`) and migrations applied (`make migrate`):
    POSTGRES_HOST=localhost POSTGRES_USER=... POSTGRES_PASSWORD=... POSTGRES_DB=... \
    pytest tests/test_alert_store_integration.py
(the password stays in your shell; never put it in a file in this repository).

Every alert the tests write has icao24 starting with "fa" and a start time in 2020, and the tests
remove exactly those rows afterwards. Live alerts are never touched.
"""

import os
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from skystream_ingest.alerts import Alert, make_alert_id
from skystream_ingest.pg_alert_store import AsyncpgAlertStore

POSTGRES_HOST = os.environ.get("POSTGRES_HOST")

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not POSTGRES_HOST, reason="POSTGRES_HOST is not set"),
]

T0 = datetime(2020, 1, 1, tzinfo=UTC)
CLEANUP = "DELETE FROM alerts WHERE icao24 LIKE 'fa%' AND t_start < '2021-01-01'"


def alert(
    status: str = "open", seconds: int = 0, icao24: str = "fa0001", **fields: object
) -> Alert:
    base = Alert(
        alert_id=make_alert_id("go_around", icao24, T0),
        kind="go_around",
        severity="medium",
        status="open",
        icao24=icao24,
        callsign="TST123",
        t_start=T0,
        t_updated=T0 + timedelta(seconds=seconds),
        t_closed=None,
        lat=30.0,
        lon=-97.0,
        reason="Went around at KFAK runway 09: descended to 600 ft, then climbed 500 ft.",
    )
    closed = T0 + timedelta(seconds=seconds) if status == "closed" else None
    return replace(base, status=status, t_closed=closed, **fields)  # type: ignore[arg-type]


class Db:
    def __init__(self, store: AsyncpgAlertStore, connection: asyncpg.Connection) -> None:
        self.store = store
        self.connection = connection

    async def row(self, icao24: str = "fa0001") -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            "SELECT * FROM alerts WHERE alert_id = $1", make_alert_id("go_around", icao24, T0)
        )


@pytest.fixture
async def db() -> AsyncIterator[Db]:
    host, user = os.environ["POSTGRES_HOST"], os.environ["POSTGRES_USER"]
    port = int(os.environ.get("POSTGRES_PORT", "5432"))
    password, database = os.environ["POSTGRES_PASSWORD"], os.environ["POSTGRES_DB"]
    store = AsyncpgAlertStore(host=host, port=port, user=user, password=password, database=database)
    connection = await asyncpg.connect(
        host=host, port=port, user=user, password=password, database=database
    )
    await connection.execute(CLEANUP)
    try:
        yield Db(store, connection)
    finally:
        await connection.execute(CLEANUP)
        await connection.close()
        await store.close()


async def test_a_new_alert_is_inserted(db: Db) -> None:
    assert await db.store.upsert([alert("open", 5)]) == 1
    row = await db.row()
    assert row is not None
    assert (row["status"], row["kind"], row["severity"], row["callsign"]) == (
        "open",
        "go_around",
        "medium",
        "TST123",
    )


async def test_a_newer_state_updates_the_row(db: Db) -> None:
    await db.store.upsert([alert("open", 5)])
    newer = alert("updated", 20, lat=30.2, reason="Still going around.")
    assert await db.store.upsert([newer]) == 1
    row = await db.row()
    assert row is not None
    assert (row["status"], row["lat"], row["reason"]) == ("updated", 30.2, "Still going around.")
    assert row["t_updated"] == T0 + timedelta(seconds=20)


async def test_an_older_state_is_ignored(db: Db) -> None:
    await db.store.upsert([alert("closed", 60)])
    assert await db.store.upsert([alert("updated", 30)]) == 0
    row = await db.row()
    assert row is not None and row["status"] == "closed"


async def test_at_the_same_time_the_further_along_state_wins(db: Db) -> None:
    await db.store.upsert([alert("updated", 40)])
    assert await db.store.upsert([alert("open", 40)]) == 0
    assert await db.store.upsert([alert("closed", 40)]) == 1
    row = await db.row()
    assert row is not None and row["status"] == "closed"
    assert row["t_closed"] == T0 + timedelta(seconds=40)


async def test_the_same_batch_twice_is_harmless(db: Db) -> None:
    batch = [alert("open", 5), alert("updated", 9), alert("closed", 20)]
    assert await db.store.upsert(batch) == 3
    assert await db.store.upsert(batch) == 0
    count = await db.connection.fetchval("SELECT count(*) FROM alerts WHERE icao24 = 'fa0001'")
    assert count == 1


async def test_a_missing_callsign_does_not_erase_a_known_one(db: Db) -> None:
    await db.store.upsert([alert("open", 5)])
    await db.store.upsert([alert("updated", 9, callsign=None)])
    row = await db.row()
    assert row is not None and row["callsign"] == "TST123"


async def test_two_aircraft_are_two_rows(db: Db) -> None:
    await db.store.upsert([alert(icao24="fa0001"), alert(icao24="fa0002")])
    count = await db.connection.fetchval("SELECT count(*) FROM alerts WHERE icao24 LIKE 'fa%'")
    assert count == 2
