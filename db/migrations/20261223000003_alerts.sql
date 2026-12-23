-- migrate:up
-- One row per alert; alert_id is stable (aircraft + kind + start time), so processing the same
-- reports twice updates the same row. Columns match schemas/alert.v1.json.
CREATE TABLE alerts (
  alert_id    text         PRIMARY KEY,
  kind        text         NOT NULL
              CHECK (kind IN ('emergency_squawk', 'rapid_descent', 'go_around', 'holding')),
  severity    text         NOT NULL CHECK (severity IN ('high', 'medium', 'low')),
  status      text         NOT NULL CHECK (status IN ('open', 'updated', 'closed')),
  icao24      text         NOT NULL,
  callsign    text,
  t_start     timestamptz  NOT NULL,
  t_updated   timestamptz  NOT NULL,
  t_closed    timestamptz,
  lat         double precision,
  lon         double precision,
  reason      text         NOT NULL
);

-- "Open alerts" and "alerts for one aircraft" are the API's two alert queries.
CREATE INDEX alerts_status_updated_idx ON alerts (status, t_updated DESC);
CREATE INDEX alerts_icao24_start_idx ON alerts (icao24, t_start DESC);

-- migrate:down
DROP TABLE alerts;
