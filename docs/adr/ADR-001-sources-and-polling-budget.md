# ADR-001: Pluggable source adapters and OpenSky two-tier polling on a credit budget

Status: accepted
Date: 2026-12-22

## Context

SkyStream needs live aircraft positions from a source that is free for a student project. In
2026 airplanes.live went feeder-only and adsb.lol tightened its limits, so the source can
change under us. OpenSky's free "standard" account gets 4,000 credits a day. A whole-world
`/states/all` call costs 4 credits; an area of 25 square degrees or less costs 1.
Positions are never fresher than 5 seconds at the source for logged-in users.

## Decision

- The collector reads from source adapters that all produce the same `Batch` of
  `PositionEvent`s (`sources.py`). Adapters: OpenSky (this task), a home receiver and
  recorded files (later). Nothing after the collector knows which source a report came from,
  apart from the `source` field.
- OpenSky is polled in two tiers: the whole world every 150 s (4 credits) and a focus box
  every 60 s (1 credit). Default focus box: latitude 29.5 to 34.5, longitude -99.5 to -94.5
  (DFW, Houston, Austin and San Antonio, exactly 25 square degrees). Daily spend:
  576 x 4 + 1,440 x 1 = 3,744 credits, leaving 256 spare for restarts and retries.
- The scheduler (`scheduler.py`) is pure logic with an injected clock. It reads
  `X-Rate-Limit-Remaining`; if the credits left are fewer than the schedule would spend before
  the next reset, it slows both tiers by the same factor (spend / remaining x 1.05). It obeys
  `X-Rate-Limit-Retry-After-Seconds` on a 429, backs off 5 s doubling to 300 s on network or
  server errors, waits 60 s after an authentication failure, and pauses until the reset when
  fewer credits remain than the cheapest call costs. Requests are sent one at a time. If it
  falls behind it skips missed slots instead of sending a burst.
- Authentication uses OAuth2 client credentials. The token is cached and refreshed 60 s before
  its 30-minute expiry; on a 401 it refreshes once and retries once.
- Each state vector is converted once with the Milestone 1 helpers. `t_position` is
  OpenSky's `time_position`; `t_received` is the time the HTTP reply arrived. Rows without a
  position, with the wrong shape, or that break the event schema are dropped and counted by
  reason (`no_position`, `malformed_row`, `invalid_<field>`).
- The HTTP layer is a small interface (`http.py`) with a real `httpx` implementation, so all
  logic is tested with recorded replies and no test touches the network.

## Alternatives

- airplanes.live, adsb.lol, ADS-B Exchange, FlightAware, FAA SWIM: closed, too limited, paid
  or needing company onboarding (see docs/design.md).
- One tier only: a world snapshot every 150 s is too coarse for go-around detection; a focus
  box every 45 s would cost 4,224 credits, over the limit.
- Stretching only the world tier when credits run low: keeps the focus box fresh but lets the
  world view go stale. Not chosen; can be changed in `stretched_interval`.

## Consequences

- Assumption: the daily credit reset is at 00:00 UTC. The OpenSky docs only say "Daily".
  It is configurable (`OPENSKY_CREDIT_RESET_UTC_HOUR`) and must be checked against the first
  day of real logs and the account page.
- The REST API does not return MLAT positions today; the schema still allows `mlat`.
- Without a home receiver, focus-area positions are about 60 s apart, so go-around and holding
  detection are coarse. The README must say so.
- `parse_states` drops a whole report for any schema violation, including a malformed optional
  field such as the squawk code. This is visible in the drop counters.
- Revisit with a receiver (8,000 credits a day as an active feeder) or a paid licence.
