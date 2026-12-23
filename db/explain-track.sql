-- Plan and timing of the 30-minute flight-track query (docs/design.md: track queries read one
-- aircraft's recent positions). Picks the aircraft with the most reports in the last 30 minutes.
SELECT icao24 AS pick
FROM positions
WHERE t_position > now() - interval '30 minutes'
GROUP BY icao24
ORDER BY count(*) DESC
LIMIT 1
\gset

\echo Aircraft: :pick

EXPLAIN (ANALYZE, BUFFERS)
SELECT t_position, lat, lon, alt_baro_ft, gs_kt, track_deg
FROM positions
WHERE icao24 = :'pick'
  AND t_position > now() - interval '30 minutes'
ORDER BY t_position;
