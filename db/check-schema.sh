#!/usr/bin/env bash
# Checks that the database really has the schema docs/design.md describes.
#
#   PSQL_CMD   command that reads SQL on stdin and prints bare values (psql -qAt).
#              `make schema-check` sets it for the local compose stack; CI sets its own.
#   FULL=1     also insert test rows, compress a chunk and test idempotent inserts.
#              Leaves a test aircraft (icao24 ffffff) behind, so use it on throwaway databases.
set -uo pipefail

: "${PSQL_CMD:?set PSQL_CMD (see the comment at the top of this file)}"
failures=0

check() {  # check "what is being checked" "SQL returning one value" "expected value"
  local name="$1" sql="$2" expected="$3" actual
  if ! actual="$(printf '%s\n' "$sql" | eval "$PSQL_CMD" 2>&1)"; then
    echo "FAIL  $name -> SQL error: $actual"
    failures=$((failures + 1))
  elif [ "$actual" = "$expected" ]; then
    echo "PASS  $name"
  else
    echo "FAIL  $name -> expected '$expected', got '$actual'"
    failures=$((failures + 1))
  fi
}

check "positions is a hypertable" \
  "SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_name = 'positions';" 1
check "chunks are 6 hours" \
  "SELECT time_interval FROM timescaledb_information.dimensions WHERE hypertable_name = 'positions';" \
  "06:00:00"
check "UNIQUE (icao24, t_position) exists" \
  "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'positions_icao24_t_position_key';" \
  "UNIQUE (icao24, t_position)"
check "compression policy is 1 day" \
  "SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = 'positions' AND proc_name = 'policy_compression' AND (config->>'compress_after')::interval = interval '1 day';" 1
check "retention policy is 14 days" \
  "SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = 'positions' AND proc_name = 'policy_retention' AND (config->>'drop_after')::interval = interval '14 days';" 1
check "alerts has a primary key on alert_id" \
  "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'alerts'::regclass AND contype = 'p';" \
  "PRIMARY KEY (alert_id)"
check "airports and runways exist" \
  "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name IN ('airports', 'runways');" 2
check "per-minute continuous aggregate exists" \
  "SELECT count(*) FROM timescaledb_information.continuous_aggregates WHERE view_name = 'positions_per_minute';" 1
check "continuous aggregate refreshes automatically" \
  "SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = 'positions_per_minute' AND proc_name = 'policy_refresh_continuous_aggregate';" 1

if [ "${FULL:-0}" = "1" ]; then
  row="('2026-01-01T00:00:00Z', 'ffffff', 30.0, -97.0, 1, '2026-01-01T00:00:01Z')"
  insert="INSERT INTO positions (t_position, icao24, lat, lon, source, t_received) VALUES $row ON CONFLICT (icao24, t_position) DO NOTHING;"
  check "inserting the same row twice stores it once" \
    "$insert $insert SELECT count(*) FROM positions WHERE icao24 = 'ffffff';" 1
  check "a compressed chunk still returns the row" \
    "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('positions') c; SELECT count(*) FROM positions WHERE icao24 = 'ffffff';" \
    "$(printf '1\n1')"
fi

if [ "$failures" -gt 0 ]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "all schema checks passed"
