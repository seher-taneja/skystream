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
