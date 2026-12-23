-- migrate:up
-- Position history (docs/design.md, "Decision: storage in TimescaleDB").
-- Column names and units match schemas/position.v1.json.
CREATE TABLE positions (
  t_position   timestamptz      NOT NULL,
  icao24       text             NOT NULL,
  callsign     text,
  lat          double precision,
  lon          double precision,
  alt_baro_ft  integer,
  alt_geo_ft   integer,
  gs_kt        real,
  track_deg    real,
  vrate_fpm    integer,
  on_ground    boolean,
  squawk       char(4),
  source       smallint         NOT NULL,
  t_received   timestamptz      NOT NULL,
  -- Makes inserts idempotent: INSERT ... ON CONFLICT (icao24, t_position) DO NOTHING.
  -- TimescaleDB requires the time column in every unique index; this one has it.
  CONSTRAINT positions_icao24_t_position_key UNIQUE (icao24, t_position),
  -- 1 = opensky, 2 = receiver, 3 = replay (same order as the "source" enum in the schema)
  CONSTRAINT positions_source_known CHECK (source IN (1, 2, 3))
);

-- 6-hour chunks (about 1.4 million rows each at ~65 reports a second).
SELECT create_hypertable('positions', by_range('t_position', INTERVAL '6 hours'));

-- Compress chunks older than 1 day: one compressed segment per aircraft, newest first, so a
-- flight-track query reads only that aircraft's segment.
ALTER TABLE positions SET (
  timescaledb.enable_columnstore,
  timescaledb.segmentby = 'icao24',
  timescaledb.orderby = 't_position DESC'
);
CALL add_columnstore_policy('positions', after => INTERVAL '1 day');

-- Keep 14 days; older chunks are dropped whole, which is instant.
SELECT add_retention_policy('positions', INTERVAL '14 days');

-- migrate:down
DROP TABLE positions;
