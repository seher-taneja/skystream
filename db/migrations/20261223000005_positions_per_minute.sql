-- migrate:up
-- Reports per minute per 1-degree cell, for charts (docs/design.md: "aircraft per minute per
-- region"; the region is a 1-degree cell, the same grid the detectors and API use).
-- This counts reports, not distinct aircraft: whether COUNT(DISTINCT) is allowed in a
-- continuous aggregate is not stated in the TimescaleDB docs I could read.
-- WITH NO DATA lets this run inside dbmate's transaction; the policy below fills it in.
CREATE MATERIALIZED VIEW positions_per_minute
WITH (timescaledb.continuous) AS
SELECT
  time_bucket(INTERVAL '1 minute', t_position) AS bucket,
  floor(lat)::smallint                         AS lat_cell,
  floor(lon)::smallint                         AS lon_cell,
  count(*)                                     AS reports
FROM positions
WHERE lat IS NOT NULL AND lon IS NOT NULL
GROUP BY bucket, lat_cell, lon_cell
WITH NO DATA;

SELECT add_continuous_aggregate_policy(
  'positions_per_minute',
  start_offset      => INTERVAL '1 hour',
  end_offset        => INTERVAL '1 minute',
  schedule_interval => INTERVAL '1 minute'
);

-- migrate:down
DROP MATERIALIZED VIEW positions_per_minute;
