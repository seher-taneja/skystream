# The life of one report

What happens to a single position report, from the aircraft to the screen. The reasons are in
[design.md](design.md) and the [decision records](adr/).

Example: flight `SWA123`, aircraft address `a1b2c3`, climbs out of Austin.

**1. Collected.** The aircraft broadcasts its position; a volunteer's receiver passes it to OpenSky. SkyStream's
collector asks OpenSky for Texas every 60 seconds and for the whole world every 150, which just fits the free daily
budget of 4,000 credits. It converts metres to feet and m/s to knots, drops impossible and repeated reports, and
notes two times: `t_position` (when the aircraft was there) and `t_received` (when SkyStream heard of it).

**2. Published.** The report goes to the Kafka topic `positions.v1` with the key `a1b2c3`. The key decides the
partition, so all reports of one aircraft stay in order. From here on the collector is not needed: if it stops, or a
reader does, nothing in the topic is lost.

**3. Read four times, independently.** Each reader has its own position in the topic, so a slow one never holds up the
others.

| Reader | Does | If it stops |
|---|---|---|
| db-writer | inserts batches into TimescaleDB; a repeated row is ignored | continues where it stopped |
| state-cache | keeps the newest state in Redis; a small script refuses older reports | Redis refills within minutes |
| detectors | update this aircraft's state machines | re-read 15 minutes to rebuild their memory |
| API | updates its own in-memory map | starts with the state from Redis |

Each reader commits its position only *after* its work is stored. A crash in between means doing that work again, and
every write is built so that twice has the same effect as once. This is at-least-once delivery with idempotent writes.

**4. Checked.** If the report completes a pattern, for example a descent to an airport followed by a climb without
landing, the detectors publish an alert to `alerts.v1`. Its ID is made from the kind, the aircraft and the start time,
so the same event found again after a restart updates the alert instead of creating a second one.

**5. Pushed.** The API holds every aircraft in memory, sorted into 1-degree squares. Every 250 ms it compares, for each
connected browser, what is in that browser's view with what it was last sent, and sends only the difference over a
WebSocket. A browser that is still busy with the last message is skipped; next time it gets the latest state, not a
backlog. Alerts go first and wait in a queue, because they must not be skipped.

**6. Shown.** The browser turns the icon and moves it, updates the table, and announces a new alert to screen readers.
95% of reports get here within a second of being received in step 1.

**Meanwhile, history.** A request for a flight's track or an airport's board reads TimescaleDB. The API keeps the answer
in Redis for 15 to 20 seconds. If the answer expires under load, one request fetches it and the others wait for it. If
Redis is down, the API asks the database directly.

## Where to find it

| Step | Code |
|---|---|
| Collector | `ingest/src/skystream_ingest/collector.py`, `sources.py`, `scheduler.py` |
| Writers and detectors | `db_writer.py`, `state_cache.py`, `detector_service.py`, `rules.py`, `rapid_descent.py` |
| Event format | `schemas/position.v1.json`, `schemas/alert.v1.json` (used by the Python and the Java tests) |
| Live updates | `api/src/main/java/dev/skystream/api/live/` |
| Cache | `api/src/main/java/dev/skystream/api/cache/` |
| Page | `web/src/` |
| Load and failure tests | `loadtest/` |
