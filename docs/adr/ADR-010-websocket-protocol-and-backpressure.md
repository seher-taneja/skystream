# ADR-010: WebSocket protocol, conflated deltas and backpressure

Status: proposed (Milestone 7 written; review it, then change to accepted)
Date: 2026-12-30

## Context

A browser must see changes within a second, only for the part of the map it shows, even when 9,000
reports arrive at once or the browser is slow. docs/design.md ("Decision: live updates over
WebSocket") fixes the protocol and the 250 ms rhythm. This record explains how it is built.

## Decision

**Protocol** at `/ws/live`. In: `viewport`, `pong`. Out: `snapshot`, `delta`, `alert`, `ping`, and
`error` (added, so a bad message is explained instead of ignored). An alert has the fields of
schemas/alert.v1.json, so its ID is `alert_id` (the design's example shortens it to `id`).

**Added in Milestone 8** to measure the delay up to the browser: `ping` carries `round_trip_ms` of the
previous ping, a `delta` lists in `filled` the aircraft whose state came from Redis (old, so not to be
measured), and the browser sends `delays` (`delays_ms`, at most 20 numbers) every 10 s.

**One live map per API instance.** `LiveMap` is a `ConcurrentHashMap` updated with `merge`. Merge
compares and stores in one atomic step per aircraft, so racing threads can never put an older
position back. A 1-degree grid narrows a view to a few squares; the exact position is then checked.

**Its own Kafka group** (`skystream-api-{instanceId}`), starting at the newest event. A restarted API
fills each requested view from Redis; the "newer wins" rule settles any difference.

**Conflation.** Each change gets a number. A browser remembers the number it was sent per aircraft.
Every 250 ms it is sent the aircraft whose number differs: 50 reports in between are one update.

**Backpressure.** One send at a time per browser, on its own virtual thread. While a send is stuck,
ticks skip that browser and queue no positions; the next one sends only the latest states. That is
safe because a new position replaces the old one. Alerts do not replace each other, so they wait in
a queue of 100, are sent first, and an overflow disconnects the browser: it reconnects and reads
`/api/v1/alerts` instead of missing one without knowing. A send stuck for 10 s also disconnects.

**Repeated alerts are filtered.** After a restart the detectors publish 15 minutes again (ADR-004).
The API passes on only a newer state of each alert ID, so nobody is told twice.

## Threads

| Thread | Does | Touches |
|---|---|---|
| Kafka listeners (one per topic) | update the live map, queue alerts | LiveMap, alert queues (both thread-safe) |
| live-scheduler (one) | every 250 ms starts flushes; pings; removes stale aircraft | flags per browser (atomic) |
| live-flush (virtual, at most one per browser) | builds and sends snapshot or delta | that browser's "already sent" list, which no other thread reads |
| Tomcat | receives viewport and pong | leaves the view for the next flush |

## Alternatives

- Forward every report: simple, but a burst floods slow browsers.
- Measure the bytes waiting in the session buffer to find slow browsers (the first plan). With one
  send at a time that buffer is always empty, so "is the last send finished?" is the exact test.
  Spring's `ConcurrentWebSocketSessionDecorator` stays as the safety limit the design asks for.
- Server-sent events, STOMP, polling: see docs/design.md.

## Consequences

- Alerts go to every browser, not only to those looking at that place. They are rare.
- Every restart leaves an unused consumer group in Kafka; Kafka removes it after 7 days.
- A browser may ask for at most 10 by 10 degrees, as in the REST API. Zoomed out further, the page
  asks the user to zoom in (ADR-011).
- Browser delays are what browsers claim. Anyone can send false ones, so use them for measuring in
  Milestone 9 with our own browsers, never for a decision the API makes.
- `server_delay` runs from t_received to the moment of sending. It leaves out the source's polling
  interval, and the network to the browser.
- Metrics: `skystream_api_live_*` (clients, aircraft, messages by type, skipped ticks, forced
  disconnects, bad events, server_delay, browser_delay and ping_round_trip histograms).

## Tests

Rules without Spring or a network (`LiveMapTest`, `LiveHubTest`, `RedisSnapshotSourceTest`), and
`LiveWebSocketIntegrationTest`: a real Kafka broker inside the test, Tomcat and a real WebSocket.
