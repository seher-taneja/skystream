# ADR-007: TimescaleDB schema, chunks, compression and retention

Status: proposed (migrations written, not yet run by Claude; Seher runs them locally and in CI)
Date: 2026-12-23

## Context

docs/design.md ("Decision: storage in TimescaleDB") fixes the storage engine and the main
choices. This ADR records how they were turned into SQL, and the few choices the design leaves
open.

## Decision

- Migrations are plain SQL files in `db/migrations/`, applied by **dbmate** (chosen by Seher
  from four options: dbmate, Flyway, plain SQL plus a script, Alembic). dbmate is a single small
  binary with a small image, plain `-- migrate:up` / `-- migrate:down` files, and runs the same
  way in compose, CI and AWS. Flyway was the main alternative (more widely known, but needs a
  JVM and its free edition has no down migrations).
- `positions` is a hypertable on `t_position` with 6-hour chunks and
  `UNIQUE (icao24, t_position)`, exactly as in the design. Column names and units match
  `schemas/position.v1.json`.
- Compression ("columnstore" in current TimescaleDB) for chunks older than 1 day, segmented by
  `icao24`, ordered by `t_position DESC`. Retention drops chunks older than 14 days. The
  current (2.18+) names are used: `timescaledb.enable_columnstore`, `add_columnstore_policy`.
- `alerts`: primary key `alert_id`; columns match `schemas/alert.v1.json`, with CHECK constraints
  for kind, severity and status. Two indexes for the two alert queries (open alerts; alerts per
  aircraft).
- `airports` and `runways`: the OurAirports fields the detectors and airport board need; one
  runway row holds both ends; a unique key makes reloading the same CSV safe.
- `positions_per_minute`: a continuous aggregate of report counts per minute per 1-degree cell,
  refreshed every minute over the last hour. Created `WITH NO DATA` so it can run inside the
  migration transaction.

## Choices not in the design (mine, change if you disagree)

- `source` is a smallint: 1 opensky, 2 receiver, 3 replay, enforced by a CHECK constraint.
- The aggregate counts **reports**, not distinct aircraft: the docs I could read do not say
  whether `COUNT(DISTINCT ...)` is allowed in a continuous aggregate. Revisit when checked.
- "Region" in "aircraft per minute per region" is a 1-degree cell (the same grid as the
  detectors and API).
- The aggregate itself has no retention policy (it is small: a few dozen cells per minute).

## Consequences

- Idempotent writes: `INSERT ... ON CONFLICT (icao24, t_position) DO NOTHING` (milestone 3b).
- `db/check-schema.sh` verifies the result; CI runs it on a fresh database, also rolls every
  migration back and applies them again.
- The migrate password in `.env` must be URL-safe (it goes into a connection URL).
