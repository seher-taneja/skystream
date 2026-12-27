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

## Second half: the API's cache (Milestone 6b)

The track and airport-board endpoints read TimescaleDB, which is slower than Redis, so the API
keeps their answers in Redis for a short time (cache-aside).

- **Keys and expiry:** `cache:track:{icao24}:{minutes}` 15 s and `cache:board:{airport}` 20 s, each
  plus a random 0 to 5 whole seconds (`Jitter`). A promise of "at most 20 seconds old" is simple
  and enough for these views; invalidating on every new report would empty the cache constantly.
- **Why jitter:** entries written in the same burst would otherwise expire in the same second and
  be reloaded together.
- **Single flight** (`SingleFlight`): when a key is missing and many requests ask for it at once,
  one loads it from the database and the others wait for that result. It works inside one API
  instance only; two instances may each load once, which is acceptable. The loader looks in the
  cache once more before querying, in case another request has just filled it.
- **Redis is an optimisation, never a requirement.** If caching is switched off
  (`SKYSTREAM_API_CACHE_ENABLED=false`, used for the on/off measurement), the breaker is open, or
  Redis fails, the answer comes from the database. A bad cached value (not valid JSON) is
  ignored and replaced.
- **Circuit breaker** (`CircuitBreaker`, hand-written, about 50 lines): 5 Redis failures within
  10 s open it; while open, Redis is not tried (15 s); then one probe request decides whether it
  closes. A hand-written breaker was chosen over Resilience4j to keep it short enough to explain
  line by line.
- **Not covered by the breaker:** the live endpoints (box, one aircraft, callsign search) read
  only from Redis and have no database fallback, so a Redis outage gives HTTP 503 there. The
  design's "the map keeps working from the API's memory" is provided by the WebSocket service in
  Milestone 7.
- **Metrics:** `skystream_api_cache_requests_total{endpoint,result}` with result hit, miss, bypass
  or error; `skystream_api_cache_fallbacks_total{endpoint}`; gauge
  `skystream_api_redis_breaker_open` (1 while Redis is being skipped).
- **Not cached:** errors (an unknown airport is a 404 thrown by the loader, never stored).
