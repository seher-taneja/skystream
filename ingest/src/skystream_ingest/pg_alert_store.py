"""The real alert store, built on asyncpg. Verified by tests/test_alert_store_integration.py."""

import asyncio
import logging
from collections.abc import Sequence

import asyncpg

from skystream_ingest.alerts import Alert
from skystream_ingest.db_writer import StoreRejected, StoreUnavailable

log = logging.getLogger(__name__)

COMMAND_TIMEOUT_S = 10.0

# An alert record replaces the stored one only if it is newer: a later t_updated wins, and for the
# same t_updated closed beats updated beats open. So re-processing old reports after a restart can
# never move an alert backwards, and a closed alert stays closed. kind, icao24 and t_start are
# part of the alert_id, so they never change.
RANK = "CASE {} WHEN 'closed' THEN 3 WHEN 'updated' THEN 2 ELSE 1 END"
UPSERT = f"""
INSERT INTO alerts
  (alert_id, kind, severity, status, icao24, callsign,
   t_start, t_updated, t_closed, lat, lon, reason)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (alert_id) DO UPDATE SET
  severity  = EXCLUDED.severity,
  status    = EXCLUDED.status,
  callsign  = COALESCE(EXCLUDED.callsign, alerts.callsign),
  t_updated = EXCLUDED.t_updated,
  t_closed  = EXCLUDED.t_closed,
  lat       = EXCLUDED.lat,
  lon       = EXCLUDED.lon,
  reason    = EXCLUDED.reason
WHERE (EXCLUDED.t_updated, {RANK.format("EXCLUDED.status")})
    > (alerts.t_updated,   {RANK.format("alerts.status")})
"""


class AsyncpgAlertStore:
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
                min_size=1, max_size=2, command_timeout=COMMAND_TIMEOUT_S, **self._connect_args
            )
        assert self._pool is not None
        return self._pool

    async def upsert(self, alerts: Sequence[Alert]) -> int:
        """Apply the alerts in order; returns how many changed the table (the rest were stale)."""
        changed = 0
        try:
            pool = await self._ensure_pool()
            async with pool.acquire() as connection, connection.transaction():
                for a in alerts:
                    tag = await connection.execute(
                        UPSERT,
                        a.alert_id,
                        a.kind,
                        a.severity,
                        a.status,
                        a.icao24,
                        a.callsign,
                        a.t_start,
                        a.t_updated,
                        a.t_closed,
                        a.lat,
                        a.lon,
                        a.reason,
                    )
                    changed += int(tag.rsplit(" ", 1)[-1])  # "INSERT 0 1" -> 1
        except (asyncpg.DataError, asyncpg.IntegrityConstraintViolationError) as error:
            raise StoreRejected(type(error).__name__ + ": " + str(error)) from None
        except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as error:
            raise StoreUnavailable(type(error).__name__ + ": " + str(error)) from None
        return changed

    async def close(self) -> None:
        pool, self._pool = self._pool, None
        if pool is not None:
            await asyncio.wait_for(pool.close(), timeout=10.0)
