# ADR-008: Redis data structures for live aircraft state (first half: the state-cache service)

Status: proposed (code and tests written; Seher runs them locally and in CI)
Date: 2026-12-23

The second half (response caches, expiry-based caching, stampede protection) is written with the
API milestone.

## Context

docs/design.md ("Decision: Redis for live state and caches") says what the API must be able to
do: show every aircraft currently in the air, fast, and find the ones inside a map box. The
database holds history; Redis holds only "where is everything right now". The state-cache
service reads `positions.v1` and keeps Redis current. Kafka delivers at-least-once and only
guarantees order within one aircraft's partition, so the service must cope with duplicates,
replays and late arrivals.

## Decision

Three structures per aircraft, all written by one Lua script so they never disagree:

- `aircraft:{icao24}` is a **hash** with the latest report (callsign, lat, lon, altitude,
  speed, track, vertical rate, on_ground, squawk, both timestamps and `t_position_ms`). It has a
  **6-minute expiry** (`EXPIRE`), renewed on every accepted report.
- `aircraft:geo` is a **GEO set** (a sorted set under the hood). `GEOSEARCH ... BYBOX` is how the
  API asks "which aircraft are in this map box".
- `aircraft:seen` is a **sorted set** scored by `t_position` in milliseconds. It is the
  single source of "when did we last accept a report for this aircraft".

**Atomic check.** The script reads the stored time from `aircraft:seen`. If the new report is
not strictly newer, it changes nothing and returns 0. Otherwise it replaces the hash (keeping the
old callsign if the new report has none), renews the expiry, and updates both sets. Redis runs a
script as one uninterrupted step, so two writers (or a replay running next to live traffic)
cannot interleave, and an old report can never overwrite a newer one. Equal times count as
duplicates and are ignored, which makes re-delivery harmless (idempotent, as ADR-004 requires).

**Why the extra sets need cleanup.** Sets cannot expire members individually, but the hash does
expire. A task runs every 30 s: it takes every member of `aircraft:seen` older than 6 minutes
and removes it from both sets (in chunks of 1,000), in a script so it cannot remove an aircraft
that was updated a moment earlier.

**Memory safety.** Compose starts Redis with `maxmemory 192mb` and `volatile-lru`: only keys with
an expiry can be evicted. The GEO and seen sets have none, so Redis can never silently drop them
and leave hashes without index entries (or the reverse). If memory ever runs out, writes fail
loudly and the service retries; that is the behaviour we want. About 10,000 aircraft use roughly
10 MB, far below the limit.

**Delivery.** The service applies a batch, then commits Kafka offsets. A Redis outage is retried
with backoff (1 s doubling to 30 s) and nothing is committed meanwhile. A brand-new consumer
group starts at `latest`, since old positions would only be ignored or expire anyway.

## Alternatives

- One JSON string per aircraft: simpler, but no per-field reads and the API would parse it every
  time. Rejected.
- Check-then-write from Python (GET, compare, SET): two round trips and a race between writers.
  Rejected; the script is the fix.
- `MULTI/EXEC` transactions: cannot branch on a value read inside them. Rejected.
- Key-expiry notifications to clean the sets: not reliable (messages can be lost). Rejected.
- Ignoring the "too old" case in Python only: events older than 6 minutes would create hashes
  that expire at once and sets entries that wait for cleanup. They are skipped before Redis.

## Consequences

- The newest report wins by event time (`t_position`), not arrival time.
- An aircraft disappears from the map within about 6.5 minutes of its last report.
- Redis is the only thing the state-cache writes; if it is wiped, it refills within a minute or
  two from live traffic (a restart of Redis also clears loaded scripts: the store reloads them).
- Redis has no password and listens on the Mac's localhost only. For AWS it stays on a private
  network; revisit before anything is exposed.
- Invalid messages are counted and skipped (not dead-lettered): Redis is derived state and the
  database path already dead-letters the same messages.
