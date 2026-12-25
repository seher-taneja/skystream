# ADR-004: At-least-once delivery with idempotent writes (first half: positions to the database)

Status: proposed (written with milestone 3b; the alerts half follows with the detectors)
Date: 2026-12-23

## Context

docs/design.md requires that no data is lost when any single service restarts, and that
duplicates are allowed internally but never show up twice in the database. Kafka can deliver a
message more than once (a consumer crashes after writing but before committing); exactly-once
across Kafka and a separate database is not available without extra machinery.

## Decision (positions path)

- **Collector to Kafka:** idempotent producer (`enable_idempotence`, `acks=all`), keyed by
  `icao24` so one aircraft's reports stay in order inside one partition. While Kafka is down,
  records wait in a bounded buffer (120 s, 30,000 records); beyond that the oldest are dropped
  and counted.
- **Kafka to database (db-writer):** at-least-once. The consumer has auto-commit off. Per batch:
  insert first (temporary table, then `INSERT ... ON CONFLICT (icao24, t_position) DO NOTHING`
  in one transaction), commit Kafka offsets second. A crash between the two causes redelivery;
  the unique key makes the repeated insert a no-op.
- **Bad input:** a message that is not a valid position event is copied unchanged to
  `positions.dlq` (headers: reason, source topic, partition, offset) before offsets are
  committed. A row the database rejects is isolated by retrying the batch row by row.
- **Outages:** if the database or the dead-letter topic is unreachable, the writer stops
  consuming, retries with growing pauses (1 s up to 30 s) and commits nothing. A failed offset
  commit (for example a rebalance) is logged and ignored, because the rows are already stored.

## Alternatives considered

- Commit offsets before inserting: simpler, but a crash loses data (at-most-once).
- Kafka transactions / exactly-once: would need a transactional sink for TimescaleDB; the
  unique key gives the same visible result with far less machinery.

## Consequences

- The same message can be dead-lettered twice if the writer crashes after the dead-letter send
  but before the commit. Dead-letter consumers must tolerate duplicates.
- Replaying recorded data twice adds no rows (checked by the integration test: the same 500
  events sent twice leave exactly 500 rows).

---

# Second half: alerts (detectors to alerts.v1 to the alerts table)

Date: 2026-12-25

## Decision

- **Stable alert IDs.** An alert's ID is `kind.icao24.start-time`, so the same reports always give
  the same ID. After a crash or restart the detectors may publish an alert again; it is the same
  alert, not a new one.
- **Publish, then commit.** The detectors publish every alert a batch produced to `alerts.v1`
  (idempotent producer, `acks=all`, key = icao24 so one aircraft's alerts stay in order) and only
  then commit the `positions.v1` offsets. A crash in between means the batch runs again and
  republishes the same alert records.
- **Rewind on start.** A new detectors process starts each partition at the first message from 15
  minutes ago (looked up by timestamp), whatever the committed offset says, and replays from there
  to rebuild each aircraft's recent history. The replay republishes alerts for that period;
  harmless because of the next point. Downtime longer than 15 minutes means alerts for the gap are
  not raised late (they would be stale anyway).
- **Upsert that only moves forward.** The alert-writer does `INSERT ... ON CONFLICT (alert_id) DO
  UPDATE ... WHERE (new t_updated, rank(new status)) > (stored t_updated, rank(stored status))`,
  with rank closed > updated > open. Duplicates, out-of-order delivery and replays after a restart
  all end in the same final row, and a closed alert never reopens.
- **Stream time, not wall time.** Aircraft are forgotten (and their alerts closed) when the newest
  report time seen is 6 minutes past their last report. The wall clock would wipe the state that a
  catch-up replay is busy rebuilding.
- **Bad input** to the alert-writer (not JSON, not alert.v1, rejected by the database) goes to
  `positions.dlq` with headers naming the reason and the source topic, like the db-writer.

## Alternatives considered

- Suppress alerts while rebuilding after a restart: avoids repeated records on `alerts.v1`, but
  needs a rule for "already published" and loses alerts if the crash was before publishing.
  Repeating records is cheaper and safe.
- A separate dead-letter topic for alerts: one more topic to look after; the headers already say
  where a message came from.

## Consequences

- `alerts.v1` can hold several records for the same alert state (replays). Anything reading it
  directly must treat records as "latest state wins", as the table does.
- The 15-minute rewind makes start-up take a few seconds (about 15 minutes of reports) and the
  detectors publish a burst of repeated alert records after each restart.
