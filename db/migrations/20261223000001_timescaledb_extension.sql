-- migrate:up
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- migrate:down
-- Intentionally empty: dropping the extension would drop every hypertable with it.
