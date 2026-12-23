"""The real database store, built on asyncpg. Verified by the integration test."""

import asyncio
import logging
from collections.abc import Sequence

import asyncpg

from skystream_ingest.db_rows import COLUMNS, Row
from skystream_ingest.db_writer import StoreRejected, StoreUnavailable

log = logging.getLogger(__name__)

_COLUMN_LIST = ", ".join(COLUMNS)

# The staging table has the same columns as positions but no constraints and no index, so
# COPY is as fast as possible. It lives only until the end of the transaction.
_CREATE_STAGE = "CREATE TEMP TABLE positions_stage (LIKE positions) ON COMMIT DROP"

# COPY cannot skip duplicates by itself; this statement can. RETURNING lets us count the rows
# that were really new (the rest were duplicates).
_INSERT_NEW = f"""
WITH inserted AS (
  INSERT INTO positions ({_COLUMN_LIST})
  SELECT {_COLUMN_LIST} FROM positions_stage
  ON CONFLICT (icao24, t_position) DO NOTHING
  RETURNING 1
)
SELECT count(*) FROM inserted
"""

COMMAND_TIMEOUT_S = 10.0


class AsyncpgStore:
    def __init__(self, *, host: str, port: int, user: str, password: str, database: str) -> None:
        self._connect_args = {
            "host": host,
            "port": port,
            "user": user,
            "password": password,
            "database": database,
        }
        self._pool: asyncpg.Pool | None = None

    async def _ensure_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                min_size=1,
                max_size=2,
                command_timeout=COMMAND_TIMEOUT_S,
                **self._connect_args,
            )
        assert self._pool is not None
        return self._pool

    async def insert(self, rows: Sequence[Row]) -> int:
        try:
            pool = await self._ensure_pool()
            async with pool.acquire() as connection, connection.transaction():
                await connection.execute(_CREATE_STAGE)
                await connection.copy_records_to_table(
                    "positions_stage", records=rows, columns=COLUMNS
                )
                inserted = await connection.fetchval(_INSERT_NEW)
                return int(inserted)
        except (asyncpg.DataError, asyncpg.IntegrityConstraintViolationError) as error:
            # The database (or the driver) refused the values themselves.
            raise StoreRejected(type(error).__name__ + ": " + str(error)) from None
        except (
            OSError,
            TimeoutError,
            asyncpg.PostgresError,
            asyncpg.InterfaceError,
        ) as error:
            # Connection trouble, restarts, timeouts, and anything unexpected: try again later.
            raise StoreUnavailable(type(error).__name__ + ": " + str(error)) from None

    async def close(self) -> None:
        pool, self._pool = self._pool, None
        if pool is not None:
            await asyncio.wait_for(pool.close(), timeout=10.0)
