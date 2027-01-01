# SkyStream: technical design and decisions

This tab fixes SkyStream's design before any code is written. The build tab that follows tells Claude Code to implement exactly this design, so every important choice is one Seher made and can defend, not one an AI made for her. Each decision gives what was chosen, why, the alternatives, the trade-offs accepted and when to choose differently. Interviewers ask "why did you do it this way?" far more often than "what does this code do?", and this tab is the answer key. The interview questions and follow-ups are in the next tab.

Version numbers here are major versions. The build tab pins exact versions after checking them on the day she starts.

## Changes from the November plan

The November guide was re-checked on December 5, 2026. Five things changed, and two of them change words on the Perfect CV.

- Event log: Apache Kafka 4 instead of Redpanda. Kafka 4 runs as a single process without ZooKeeper, so Redpanda's main advantage for a small project (one simple binary) is gone, and Kafka is the name employers and postings recognize. Perfect CV: "Redpanda (Kafka)" becomes "Apache Kafka".
- Java 25 instead of Java 21. Java 25 has been the current long-term support release since September 2025, Spring Boot 4.2 (released November 19, 2026) supports it, and Java 24 removed a known problem where virtual threads got stuck ("pinned") inside synchronized blocks. Perfect CV: "Java 21" becomes "Java 25".
- Data sources: airplanes.live closed its API to non-feeders in August 2026, adsb.lol's free limits are too tight for live use, and OpenSky now meters requests by area. A whole-world snapshot every few minutes is also too coarse to detect go-arounds. SkyStream therefore polls two areas on a credit budget and is built so that her own receiver can be plugged in later (see Data sources).
- Server size: the full stack needs about 2.75 GB of memory, which does not fit on the 2 GB t3.small or t4g.small. The plan now uses a c7i-flex.large (2 vCPUs, 4 GB), which is also on the AWS Free plan list, and stops it overnight to make the credits last.
- Edge: CloudFront now sits in front of both the website and the API. One HTTPS address, no CORS setup, no domain name to buy and no certificate to manage on the server. This replaces the Caddy reverse proxy.

## What SkyStream must do

**Functional requirements**

- Collect aircraft position reports from public sources and, optionally, from her own receiver.
- Clean them: convert units, drop duplicates and impossible values, keep event time and arrival time.
- Keep the latest state of every aircraft and a 14-day history.
- Detect four kinds of events and raise alerts: emergency squawk, rapid descent, go-around and holding.
- Show a live map, an accessible aircraft table and an alert log in the browser, updated as reports arrive.
- Provide a REST API for aircraft details, flight tracks, airport boards, open alerts and callsign search.
- Replay recorded data at up to 10 times normal speed for testing and load tests.

**Non-functional requirements (the numbers the design is judged against)**

- Freshness: 95 percent of reports reach the browser within 1 second of arriving at SkyStream (p95 under 1 s).
- Throughput: handle a 10x replay without falling behind (consumer lag returns to near zero after each burst).
- No lost data when any single service restarts. Duplicates are allowed internally but never show up twice in the database or as two alerts.
- Reads: the most common API reads come from Redis; target 90 percent or more of cacheable reads.
- Accessibility: WCAG 2.1 AA for the web page.
- Cost: runs on one computer at no cost (was: inside the AWS Free plan credits; see ADR-012).
- Operability: one command starts everything locally; every service reports health and metrics; no secrets in Git.

**Back-of-the-envelope capacity estimate**

Interviewers often ask for this, so know how it is derived.

- A whole-world OpenSky snapshot holds about 8,000 to 10,000 aircraft. At one snapshot every 150 seconds that averages about 60 reports a second, but it arrives as a burst of roughly 9,000 at once.
- The focus area (about 5 by 5 degrees around a busy hub) holds a few hundred aircraft. At one snapshot every 60 seconds that adds about 5 reports a second.
- An optional home receiver hears roughly 100 to 300 aircraft within 150 to 250 nautical miles, with fresh positions every second or two: up to about 300 reports a second.
- Daily rows without a receiver: about 65 reports a second times 86,400 seconds, or about 5.6 million rows. At about 100 to 150 bytes per row with its index, that is under 1 GB a day before compression. TimescaleDB compression typically shrinks this kind of data by 90 percent or more, so 14 days fit easily on a 30 GB disk.
- With a receiver, store every receiver report for the detectors but downsample stored history to one row per aircraft every 5 seconds, which keeps storage in the same range.
- A 10x replay means 650 to 3,000 reports a second, which a single Kafka broker and one Python consumer per partition handle comfortably. The point of the load test is to prove that, and to find the first bottleneck.

## Architecture overview

```
OpenSky API          Home receiver (optional)     Recorded files (replay)
(OAuth2, credits)    (readsb JSON, every 1 s)     (gzipped JSON lines)
        \                     |                         /
         +----------- Collector (Python asyncio) -------+
              convert units, validate, dedupe, add timestamps
                              |
           Kafka topic positions.v1   (key = icao24, 6 partitions)
        +---------------+-----+-----------+---------------------+
        |               |                 |                     |
    db-writer      state-cache        detectors           API instances
    (Python)       (Python)           (Python)            (Java 25, Spring Boot 4.2)
    batch inserts  latest state +     per-aircraft        read positions + alerts,
    into the       GEO index in       state machines      push updates by WebSocket,
    database       Redis                  |               REST, cache-aside in Redis
        |               |                 v                     ^
        v               v         Kafka topic alerts.v1 --------+
   TimescaleDB       Redis 8              |
   (history,         (live state,         v
    alerts)           cache)        alert-writer -> TimescaleDB
```


```
Browser: React + TypeScript + MapLibre map, accessible table, alert log
AWS: CloudFront -> S3 (website) and EC2 (API, WebSocket); all services on one EC2
```

**The life of one position report**

1. The collector fetches a snapshot, converts each state vector to SkyStream's event format (feet, knots, feet per minute), drops duplicates and impossible values, and stamps the time it arrived.
1. It publishes the event to the positions.v1 topic with the aircraft's ICAO address as the key, so every report for one aircraft lands in the same partition, in order.
1. Four consumer groups read the topic independently: the database writer, the Redis state cache, the detectors and each API instance. A slow database never delays the live map, because the live path does not wait for the database.
1. The database writer inserts reports in batches. The state cache updates the aircraft's latest-state hash and its position in the GEO index.
1. The detectors update that aircraft's state machine. If a rule fires, they publish an alert to alerts.v1.
1. Each API instance updates its in-memory copy of that aircraft. Every 250 ms it sends each connected browser only the aircraft that changed inside that browser's map view.
1. The browser moves the icon on the map, updates the table and, for alerts, announces them to screen readers.

## Decision: where the data comes from

**Decision**

A collector with pluggable source adapters. Three adapters: OpenSky (default, free), a home receiver (optional upgrade) and recorded files (for tests and replay). Everything after the collector sees one common event format and does not know which source a report came from, apart from a source field.

**How OpenSky is used**

- Authentication: OAuth2 client credentials. The collector gets a token, caches it, refreshes it before its 30-minute expiry, and on a 401 response refreshes and retries once.
- Budget: a free standard account gets 4,000 credits a day. A whole-world /states/all request costs 4 credits; an area of 25 square degrees or less costs 1.
- Plan: a whole-world snapshot every 150 seconds (576 a day, 2,304 credits) plus a focus area of about 5 by 5 degrees around one busy hub every 60 seconds (1,440 credits). Total 3,744 credits, leaving 256 spare for restarts and retries. (A 45-second focus interval would need 4,224 credits, over the limit.) The scheduler reads the X-Rate-Limit-Remaining header and stretches the intervals automatically if the day's budget is running low, and it obeys X-Rate-Limit-Retry-After-Seconds on a 429 response.
- Logged-in users get 5-second time resolution, so positions are never fresher than 5 seconds at the source.

**Why**

- Two-tier polling trades coverage against freshness under a fixed budget: the world view gives scale (the 8,000+ aircraft), the focus area gives detector-quality data for one region.
- Adapters keep the rest of the system unchanged when a source changes, which has already happened twice in 2026 (airplanes.live and adsb.lol tightened access).
- The recorded-file adapter makes tests, demos and load tests independent of a live feed that can go down or run out of credits.

**Optional upgrade: her own ADS-B receiver (needs Jay's approval for a one-time purchase)**

A USB software-defined-radio dongle tuned to 1090 MHz with a small antenna, plugged into the family's Raspberry Pi 4 (already at home; readsb needs only a small part of its power), running the free readsb decoder. It hears aircraft around Austin about once a second. It also makes her an OpenSky "active feeder" once it has been online for more than 30 percent of the month, which doubles her credits to 8,000 a day. Result: real one-second data for go-around and holding detection at Austin-Bergstrom, a faster world view, and a strong interview story ("I built my own receiver"). The collector reads readsb's aircraft.json once a second. Since the Pi is already at home, only the dongle and antenna need buying: roughly $30 to $75. In the cloud, the server reaches the Pi through Tailscale, a free private network, so no port is opened on the home router; the receiver's exact location stays out of the public repository. Nothing else in the design changes.

**Alternatives considered**

- airplanes.live: excellent data, but feeder-only since August 2026.
- adsb.lol: no key, but free limits are too tight for live use.
- ADS-B Exchange, FlightAware AeroAPI, Cirium: commercial, paid.
- FAA SWIM: official data, but needs an approved onboarding process meant for companies.
- OpenSky historical database (Trino): full-resolution history for research. Worth applying for with her UT email; if granted, it gives excellent test data for the detectors.

**Trade-offs accepted**

Without a receiver, positions in the focus area are about 60 seconds apart, so go-around and holding detection work only in the focus area and with coarse timing. The README says so.

**When I would change it**

With a paying customer: licensed feeds from several providers, merged and cross-checked.

## Decision: the event format

**Decision**

JSON events with a schema_version field, field names that include their units, and both event time and arrival time. One JSON Schema file in the repository is the contract; the Python code validates against it and the Java side has a matching record, and contract tests check both against the same sample files.

```
{"schema_version": 1, "icao24": "a1b2c3", "callsign": "UAL123", "source": "opensky",
 "position_source": "adsb", "lat": 30.1945, "lon": -97.6699,
 "alt_baro_ft": 3200, "alt_geo_ft": 3375, "gs_kt": 168.4, "track_deg": 176.0,
 "vrate_fpm": -750, "on_ground": false, "squawk": "4271",
 "t_position": "2026-12-14T18:03:05Z", "t_received": "2026-12-14T18:03:07.412Z"}
```

**Why**

- Units in names (alt_baro_ft, vrate_fpm) prevent the classic unit bug. OpenSky sends meters and meters per second; converting once, at the edge, means no rule anywhere else has to remember. (NASA lost the Mars Climate Orbiter in 1999 because one team used pound-seconds and another newton-seconds.)
- Converting to aviation units (not keeping SI) because every threshold, alert and display in aviation uses feet, knots and feet per minute.
- Event time (t_position) drives all logic, because reports arrive late and out of order. Arrival time (t_received) is kept to measure SkyStream's own delay.
- JSON is readable in logs and in Kafka tools, and at about 300 bytes per event and a few thousand events a second, its size does not matter.

**Alternatives considered**

- Avro or Protobuf with a schema registry: smaller, typed across languages, enforced compatibility. Worth it with many teams or much higher volume; extra infrastructure here.

**When I would change it**

When other teams consume the topic, or volume grows a hundredfold: move to Protobuf or Avro with a registry and compatibility checks in CI.

## Decision: cleaning and de-duplication in the collector

**Decision**

- Drop a report if its t_position is not newer than the last one seen for that aircraft. Data structure: a dictionary from icao24 to the last t_position, about 10,000 entries, a few hundred kilobytes.
- Drop impossible values: latitude outside ±90, implied speed between two reports above 1,000 knots (a position jump), altitude below −1,500 ft or above 60,000 ft.
- Strip and upper-case callsigns; treat empty strings as missing.
- Count every dropped report by reason, and expose the counts as metrics.
- When the same aircraft comes from two sources, keep whichever report has the newer t_position.

**Why**

Cleaning once at the edge keeps every consumer simple. Counting drops makes data quality visible, which is also a good interview story.

**Trade-offs accepted**

The duplicate filter lives in the collector's memory, so after a restart a few duplicates can get through. That is safe because the database ignores duplicates (see Storage).

## Decision: the event log is Apache Kafka 4

**Decision**

- One Kafka 4 broker in KRaft mode (no ZooKeeper).
- Topics: positions.v1 (6 partitions, key icao24, kept 48 hours), alerts.v1 (3 partitions, key icao24, kept 7 days), positions.dlq for events that fail validation downstream.
- Producers: idempotence on, acks=all, small batching (linger about 20 ms).
- Consumers: commit offsets only after their work is done (at-least-once).

**Why an event log at all**

- It decouples producers from consumers: the collector never waits for the database.
- It absorbs bursts: a 9,000-report snapshot lands in the log in milliseconds; consumers catch up at their own speed.
- It allows replay: a consumer can rewind and reprocess, which the detectors use after a restart and the load test uses at 10x speed.
- Several independent consumers read the same events without knowing about each other.

**Why these settings**

- Key by icao24: Kafka keeps order only within a partition, and the detectors need each aircraft's reports in order.
- 6 partitions: enough parallelism for this volume (up to 6 consumers per group) without the overhead of many small partitions. Partitions can be added later but adding them changes which partition a key goes to, so it is decided up front.
- At-least-once plus idempotent writes gives the effect of exactly-once in the results, without Kafka transactions.

**Alternatives considered**

- Redpanda: Kafka-compatible, written in C++, lower tail latency. Chosen in November for its single-binary setup; that advantage is gone now that Kafka 4 dropped ZooKeeper.
- Redis Streams: simpler and already present, but weaker durability and a smaller ecosystem for replay and consumer groups.
- RabbitMQ: a queue, messages are gone once consumed, so no replay.
- Amazon MSK or Kinesis: managed and production-grade, but not covered by the Free plan.
- No log, writing straight to the database: fewer parts, but no replay, no burst absorption and every consumer tied to the database.

**Trade-offs accepted**

One broker means no replication: if its disk fails, unconsumed events are lost. Production would run three brokers with replication factor 3 and min.insync.replicas=2.

## Decision: stream processing in plain Python consumers

**Decision**

Four small Python services built on asyncio and aiokafka: collector, db-writer, state-cache and detectors (plus an alert-writer). Each consumer service is a consumer group, so it can be scaled to up to 6 copies.

**Why**

- Her real Summer 2026 pipeline is Python asyncio, so this extends finished work rather than replacing it.
- The work is I/O-bound (network, Kafka, database), where asyncio does well.
- Separate consumer groups isolate failures and delays: the live map keeps moving even if the database is slow.

**Alternatives considered**

- Kafka Streams (Java) or Apache Flink: built-in state stores, checkpoints and exactly-once processing. The right choice when state must survive failures across many machines. Heavy for one server.
- Faust (Python stream library): the original project was abandoned; a community fork exists, but it adds a dependency for little gain at this size.
- Doing everything inside the Java API: fewer services, but it mixes ingestion, processing and serving in one process that fails as one.

**When I would change it**

When detector state gets too large to rebuild from a 15-minute replay, or the work must be spread across many servers: move detectors to Kafka Streams or Flink.

## Decision: how the detectors work

**Decision**

- One state object per aircraft, held in a dictionary keyed by icao24. Each holds a deque (a double-ended queue) of its recent reports, trimmed to the last 10 minutes (the longest window any rule needs) and capped at 60, plus the current flight phase and any open alerts.
- Reports are processed in event-time order. A report older than the newest one already processed for that aircraft is ignored for rules (it was already stored by the database writer).
- Each rule is a small state machine with named states, tested on its own.
- An alert has a stable ID made from aircraft, alert type and start time. Re-processing the same reports produces the same ID, so a restart never creates a duplicate alert.
- Alerts have a lifecycle: opened, updated, closed. An ongoing event updates one alert instead of creating new ones.
- After a restart, the detectors rebuild state by rewinding to 15 minutes ago in positions.v1 (Kafka can look up offsets by timestamp) and replaying.

**The four rules (starting values, tuned on recorded data)**

- Emergency squawk: squawk is 7500, 7600 or 7700 in two reports in a row. Severity high. Closes when the code returns to normal for two reports.
- Rapid descent: vertical rate below −5,000 feet per minute, above 10,000 feet, sustained over at least 30 seconds of reports. Severity high.
- Go-around: aircraft within 10 nautical miles of a runway threshold, heading within 20 degrees of the runway direction, gets below 1,000 feet above the airport, then climbs at least 500 feet above its lowest point without ever reporting on the ground. Runway ends, headings and airport elevation come from the free OurAirports dataset. Severity medium. Airline flights only (decided 2026-12-31 after seeing live data, see ADR-006): airline-style callsign, and never slower than 110 knots while low.
- Holding: the aircraft's track turns through a total of 360 degrees or more within 8 minutes while staying within 10 nautical miles of one point, above 3,000 feet. Severity low. Focus area or receiver data only.

**Finding nearby airports quickly**

About 4,000 airports with paved runways are loaded at start-up into a grid of 1-degree cells, a dictionary from cell to the airports in it. To find airports near an aircraft, check its cell and the 8 around it, then compute exact great-circle (haversine) distances for that short list. This turns a 4,000-item scan per report into a check of a handful.

**Why**

- Rules first, not machine learning: rules are explainable, need no labelled data and are easy to test; every alert can say exactly why it fired.
- Trimming the deque by time and capping its length keeps memory bounded no matter how long an aircraft flies: world-snapshot aircraft hold about 4 reports each, so the total stays well under 100,000 reports, roughly 10 to 20 MB.
- Stable alert IDs plus lifecycle states are what make at-least-once processing safe for alerts.

**Trade-offs accepted**

Detector state lives in memory, so a restart needs a short replay before alerts are reliable again. Thresholds are hand-tuned, so some false alarms remain; each is logged and counted.

**When I would change it**

With enough reviewed alerts to use as labels, a model could learn to rank alerts by how likely they are to be real.

## Decision: storage in TimescaleDB

**Decision**

PostgreSQL 18 with the TimescaleDB extension (the timescale/timescaledb-ha image, from the company now called TigerData). Position history goes in a hypertable, which is a table that TimescaleDB automatically splits into time-based chunks.

```
CREATE TABLE positions (
  t_position   timestamptz NOT NULL,
  icao24       text        NOT NULL,
  callsign     text,
  lat          double precision,
  lon          double precision,
  alt_baro_ft  integer,
  alt_geo_ft   integer,
  gs_kt        real,
  track_deg    real,
  vrate_fpm    integer,
  on_ground    boolean,
  squawk       char(4),
  source       smallint    NOT NULL,
  t_received   timestamptz NOT NULL,
  UNIQUE (icao24, t_position)
);
SELECT create_hypertable('positions', by_range('t_position', INTERVAL '6 hours'));
-- compress chunks older than 1 day, grouped by aircraft, newest first
-- keep 14 days (drop older chunks automatically)
```

**Key choices**

- Chunk size of 6 hours: about 1.4 million rows per chunk. A common guideline is that the chunks being written to should fit in about a quarter of memory, which matters on a 4 GB server.
- The unique key (icao24, t_position) makes inserts idempotent: INSERT ... ON CONFLICT DO NOTHING turns duplicates into no-ops. TimescaleDB requires the time column in every unique index, which this one has.
- Compression segmented by icao24 and ordered by time: a flight-track query reads only one aircraft's compressed segment, so track queries stay fast on old data.
- Retention policy drops chunks older than 14 days. Dropping a whole chunk is instant; deleting millions of rows would be slow.
- A continuous aggregate counts aircraft per minute per region for charts, refreshed automatically.
- Alerts, airports and runways are ordinary tables. Alerts have a primary key on the stable alert ID, so re-processing is safe.
- Plain latitude and longitude columns, no PostGIS: live spatial queries go to Redis, and history is looked up by aircraft and time. PostGIS is in the image if needed later.

**How the database writer inserts**

The writer collects up to 1,000 events or 500 ms, whichever comes first, copies them into a temporary table with PostgreSQL's fast COPY, and runs one INSERT ... SELECT ... ON CONFLICT DO NOTHING. COPY cannot skip duplicates by itself, which is why the temporary table is needed. It uses asyncpg, a fast asyncio PostgreSQL driver. Only after the insert succeeds does it commit the Kafka offsets.

**Alternatives considered**

- Plain PostgreSQL with manual partitioning: works, but TimescaleDB automates partitions, compression and retention.
- ClickHouse: faster for very large analytical scans, but harder to update rows and more to operate; the data here is small.
- InfluxDB: built for time series, but a different query language and weaker for relational data like alerts and airports.
- DynamoDB: managed and scalable, but no SQL for history and analytics.

**When I would change it**

For years of history: keep recent data in TimescaleDB and move older data to Parquet files in S3, queried with Athena or DuckDB.

## Decision: Redis for live state and caching

**Decision**

Redis 8 holds the latest state of every aircraft and caches the API's slower database reads.

```
KEY                       TYPE    HOLDS                          EXPIRY
aircraft:{icao24}         hash    latest fields of one aircraft  6 minutes
aircraft:geo              GEO     position of every aircraft     none; cleaned every 30 s
aircraft:seen             ZSET    icao24 -> last-seen time       none; drives the cleanup
cache:track:{icao24}:{m}  string  cached flight track (JSON)     15 s + random 0-5 s
cache:board:{airport}     string  cached airport board (JSON)    20 s + random 0-5 s
```

**Key choices**

- Expiry of 6 minutes on aircraft hashes: longer than the 150-second world polling interval, so aircraft don't flicker off the map between snapshots. The browser greys out aircraft whose last report is old, so staleness is visible.
- GEO set plus a sorted set of last-seen times: members of a GEO set cannot expire one by one, so a cleanup job removes aircraft whose last-seen time is older than 6 minutes. A GEO set is a sorted set internally, so the same removal command works on both.
- Viewport queries use GEOSEARCH with a box, answered from memory.
- Cache-aside for history: the API checks Redis, and on a miss reads TimescaleDB and stores the result with a short expiry.
- Short expiry plus a random extra (jitter) instead of invalidating on every change: airport boards and tracks change every few seconds, so invalidating on each change would empty the cache constantly and the hit rate would be near zero. A promise of "at most 20 seconds old" is simple, honest and enough for these views.
- Stampede protection: when many requests miss the same key at once, only one loads it from the database and the others wait for that result (single flight).
- Memory limit with volatile-lru eviction: only keys with an expiry can be evicted, so the GEO set and last-seen set, which have no expiry, are never thrown out under memory pressure.
- If Redis is down, the API reads TimescaleDB directly and the map keeps working from the API's own memory. A circuit breaker stops it from retrying Redis on every request while Redis is down.

**Alternatives considered**

- Valkey: the open-source fork created in 2024 when Redis changed its licence; works the same way. Redis 8 added an open-source licence option again in 2025, and the name is better known.
- Memcached: simpler and fast, but no GEO sets, sorted sets or hashes.
- Caching inside the Java process only: fastest, but every API instance has its own copy and loses it on restart.

**Trade-offs accepted**

Cached answers can be up to about 25 seconds old. One more service to run and monitor.

## Decision: the API is Java 25 with Spring Boot 4.2

**Decision**

- Spring MVC (the classic blocking web stack) with virtual threads turned on.
- Database access through Spring's JdbcClient and the HikariCP connection pool. No JPA or Hibernate.
- Kafka through Spring for Apache Kafka; Redis through Spring Data Redis with the Lettuce client.
- Endpoints under /api/v1, documented with OpenAPI. Errors use the standard Problem Details format (RFC 9457).
- Build with Gradle; tests with JUnit, AssertJ, Spring's test slices and Testcontainers.

```
GET /api/v1/aircraft?bbox=minLon,minLat,maxLon,maxLat  aircraft in a box (Redis GEOSEARCH)
GET /api/v1/aircraft/{icao24}                          latest state of one aircraft (Redis)
GET /api/v1/aircraft/{icao24}/track?minutes=30         recent track (cache-aside, database)
GET /api/v1/airports/{icao}/board                      arrivals and departures (cache-aside)
GET /api/v1/alerts?status=open                         open alerts (database)
GET /api/v1/search?callsign=UAL123                     find by callsign (Redis)
WS  /ws/live                                           live updates (next decision)
```

**Why Java and why this style**

- Java was named in 14 of the 40 postings analysed in November (more than any language except Python), and she holds the Oracle Java certification but has no Java project. This is it.
- Virtual threads let simple blocking code (JDBC calls, Redis calls) handle thousands of concurrent requests without a large thread pool. Since Java 24, a virtual thread no longer gets stuck to its carrier thread inside a synchronized block, which was the main caveat in Java 21.
- Spring WebFlux (reactive) was the older answer to high concurrency, but it needs reactive drivers end to end and code that is harder to read and debug. Virtual threads give most of the benefit with plain code.
- JdbcClient instead of JPA: the queries are time-series SQL, the heavy writes happen in Python, and an ORM would add mapping work and hidden queries for little benefit.
- Mixing languages is deliberate: Python for ingestion and processing she already had, Java for the long-running typed service. The JSON Schema event contract is what lets them work together.

**Alternatives considered**

- Python (FastAPI) for the API: one language overall, but no Java project, which is the gap this project exists to close.
- jOOQ instead of JdbcClient: type-safe SQL, excellent, but adds code generation.
- Maven instead of Gradle: equally valid; Gradle chosen for faster builds and shorter build files.
- GraalVM native image: much faster start-up and lower memory, but longer builds and extra configuration for reflection. A possible later experiment.

## Decision: live updates over WebSocket

**Decision**

- Plain WebSocket with a small JSON protocol, not STOMP and not server-sent events.
- Each API instance consumes positions.v1 and alerts.v1 in its own consumer group (a group ID that includes the instance ID), so every instance sees every event. It keeps all live aircraft in a ConcurrentHashMap and a grid index of 1-degree cells for fast viewport lookups.
- A new browser sends its map view; the server replies with a snapshot from Redis, then sends changes.
- Every 250 ms the server sends each browser only the aircraft that changed inside its view since the last send. Many reports for one aircraft within 250 ms collapse into its latest state (conflation).
- Slow clients: each session is wrapped in Spring's ConcurrentWebSocketSessionDecorator with a send-time limit and a buffer limit. When a browser falls behind, old updates are dropped rather than queued, because only the latest position matters.
- Compression: permessage-deflate on the WebSocket.

```
browser -> server  {"type":"viewport","bbox":[-98.5,29.5,-96.5,31.0]}
server -> browser  {"type":"snapshot","aircraft":[...],"server_time":"..."}
server -> browser  {"type":"delta","upserts":[...],"removes":["a1b2c3"],"server_time":"..."}
server -> browser  {"type":"alert","alert":{"id":"...","kind":"go_around",...}}
server -> browser  {"type":"ping","server_time":"..."}
browser -> server  {"type":"pong","server_time":"..."}   used to measure latency
```

**Why**

- Sending changes every 250 ms bounds the browser's work and the network traffic no matter how bursty the data is, and still meets the 1-second freshness goal.
- Filtering by view means a browser zoomed in on Texas gets a few hundred aircraft, not 9,000.
- Dropping stale updates is the right backpressure strategy for live position data; for alerts it is not, so alerts go in a separate small queue that is never dropped.

**Alternatives considered**

- Server-sent events: simpler, one-way over plain HTTP with automatic reconnect. The browser would have to reconnect to change its view, which happens constantly as people pan the map.
- STOMP over WebSocket: adds topics and subscriptions, which are not needed for one stream per browser.
- Polling the REST API every second: simplest, but wasteful and slower.

**When I would change it**

With many API instances and many users, move the fan-out to a dedicated service or a managed real-time service, and put a load balancer that supports WebSockets in front.

## Decision: the web page

**Decision**

- React 19, TypeScript and Vite.
- MapLibre GL JS (open-source WebGL maps) with free vector map tiles from OpenFreeMap (no API key). Aircraft are one GeoJSON source drawn as a symbol layer, with each icon rotated to the aircraft's track, updated at most 4 times a second.
- Live aircraft data is kept outside React's state, in a small store that React reads through useSyncExternalStore, so a burst of updates does not re-render the whole page. The table and alert log re-render at a throttled rate.
- An accessible aircraft table shows the aircraft in the current map view: sortable, searchable, 50 rows per page, with real HTML table elements.
- Alerts are announced through an assertive live region; a polite live region gives a summary at most every 30 seconds.
- Reconnects automatically with increasing delays, shows connection status, and greys out aircraft whose last report is old.

**Why**

- WebGL draws 10,000 moving icons easily; drawing them as separate page elements would not.
- Pagination instead of a virtualized endless table: virtualization only renders visible rows, which breaks screen-reader navigation unless handled with extra ARIA attributes. Fifty rows per page with search is simpler and fully accessible.
- OpenFreeMap is free with no key; the alternative of hosting map tiles in S3 (Protomaps) is a fallback if it ever becomes unavailable.

**Alternatives considered**

- Leaflet: simpler, but draws markers as page elements and struggles with thousands of them.
- deck.gl: excellent for 100,000+ points; more than needed here.
- Mapbox GL: the original of MapLibre, now under a paid licence with an API key.

## Decision: measuring the numbers on the CV

**Freshness (the "within 1 second" claim)**

- Every event carries t_position (source) and t_received (SkyStream). The API stamps the time it sends each update. Server-side delay (t_sent minus t_received) is exact because every service runs on the same machine clock.
- The browser estimates its clock offset from the server with the ping and pong messages (the same idea as NTP), then measures arrival delay. It sends a sample of measurements back to the API, which records them in a histogram.
- Report p50, p95 and p99 from histograms, never averages. Say clearly that this excludes the source's own polling interval.

**Throughput and lag**

- A replay tool reads recorded files and publishes them at 1x, 5x, 10x and higher, with fresh timestamps.
- Watch consumer lag per group, end-to-end delay and CPU and memory, and find where it first breaks.

**Cache hit rate and response time**

- Micrometer counters for hits and misses per cached endpoint; a timer for response time.
- Simulated users with k6, an open-source load tool that can drive both HTTP and WebSocket clients, viewing popular airports and aircraft during a replay.
- Run the same test with the cache on and off; report hit rate and p95 response time for both.

**Pitfall to know**

Coordinated omission: a load tester that waits for each slow response before sending the next request quietly hides the worst delays. k6 can run at a fixed arrival rate, which avoids this.

## Decision: deployment on AWS

**Not built (2027-01-01).** To avoid a monthly bill, SkyStream runs on one computer instead; see ADR-012. The plan below is kept because it is still how it would be deployed.

**Decision**

- Region us-east-1.
- One EC2 c7i-flex.large (2 vCPUs, 4 GB memory, Free-plan eligible) running everything with Docker Compose, with a 30 GB gp3 disk. Memory limits are set per container. An Elastic IP keeps the server's public address fixed across the nightly stop and start, so CloudFront's origin never changes (about $3.60 a month).
- CloudFront in front of everything: the website from a private S3 bucket (Origin Access Control), and /api/* and /ws/* forwarded to the EC2 server with caching turned off.
- The server's security group allows port 80 only from CloudFront's published address list, and CloudFront adds a secret header that the API checks, so nobody can reach the server directly.
- No SSH: administration through AWS Systems Manager Session Manager. Instance metadata version 2 required.
- Secrets (database password, OpenSky client secret, the origin header secret) in SSM Parameter Store as encrypted SecureString values, read at start-up through the instance's IAM role.
- Terraform for everything, with its state in an S3 bucket using S3's own lock file (use_lockfile), so no DynamoDB lock table is needed.
- An EventBridge Scheduler rule stops the server overnight and starts it in the morning; an AWS Budgets alert emails at small thresholds.

```
Memory budget on the 4 GB server (limits per container)
  Kafka broker (heap 512 MB)            750 MB
  TimescaleDB (shared_buffers 512 MB)   900 MB
  Redis (maxmemory 192 MB)              250 MB
  Spring Boot API (heap 384 MB)         550 MB
  Python services (5 x ~60 MB)          300 MB
  OS, Docker, page cache headroom     1,250 MB
  Total                              4,000 MB
```

**Why**

- The 2 GB Free-plan servers (t3.small, t4g.small) cannot hold this stack. c7i-flex.large is the smallest Free-plan type with 4 GB.
- One server running Docker Compose is honest about the scale and costs a fraction of managed services. The same Compose file runs on her Mac, so local and cloud behave the same.
- CloudFront gives HTTPS, caching of the website and WebSocket support without buying a domain or managing certificates on the server.
- Stopping the server for about 10 hours a night cuts its compute bill by about 40 percent and stretches the credits.

**Things to know about this setup**

- Her Mac is ARM (Apple M4); the c7i-flex server is x86. Images for the server are built for x86 in GitHub Actions, which runs on x86 machines. Locally she builds ARM images.
- The hop from CloudFront to the server is plain HTTP to the server's public address, protected only by the address list and the secret header. Production would use HTTPS to the origin through a load balancer with a certificate.

**CI/CD with GitHub Actions**

- On every pull request: Python lint, type checks and tests; Java build and tests with Testcontainers; front-end lint, unit tests and accessibility checks; Terraform format and validate; a container vulnerability scan.
- On merge to main: build images, push them to GitHub Container Registry, deploy by telling the server (through Systems Manager) to pull and restart, upload the website to S3 and refresh CloudFront.
- GitHub signs in to AWS with OpenID Connect and a role that only allows these actions. No AWS keys stored in GitHub.

**Alternatives considered (and what production would use)**

- ECS Fargate behind an Application Load Balancer, with Amazon MSK for Kafka, ElastiCache for Redis and RDS or Timescale Cloud for the database: managed, scalable and highly available, but well beyond Free-plan credits.
- CloudFront VPC origins (a 2024 feature): CloudFront can reach a server with no public address at all, which is safer and avoids the public IPv4 charge. But the server would then need a NAT gateway (about $32 a month) to reach OpenSky, so it is not used here.
- Lightsail: a cheaper fixed-price server, but outside the Free-plan credits and teaches less about core AWS.
- Kubernetes (EKS): saved for the RaftKV project, where it fits better.

## Decision: what happens when things fail

- Data source down or out of credits: the collector backs off, the map shows "data delayed" with the age of the newest report, and nothing else breaks.
- Kafka down: the collector keeps a bounded in-memory buffer (about 2 minutes), then drops the oldest reports and counts them. Consumers wait and resume from their committed offsets.
- Database down: the writer stops committing offsets, events wait in Kafka (48 hours of room), and the writer catches up when the database returns. The live map is unaffected.
- Redis down: the API falls back to the database for reads, the circuit breaker limits retries, and the live map keeps working from the API's memory. The state cache rebuilds Redis from the log when Redis returns.
- Detectors restart: rewind 15 minutes and replay to rebuild state; stable alert IDs prevent duplicate alerts.
- API restarts: browsers reconnect automatically and receive a fresh snapshot from Redis.
- Server lost: everything stops. This single point of failure is accepted for a portfolio project; Terraform can rebuild the server in minutes, but stored history is lost unless the disk is restored from an EBS snapshot (a cheap nightly snapshot schedule is an optional extra).
- Every service has a health check; Docker restarts failed containers; services shut down cleanly on stop signals, finishing their current batch and committing offsets.

## Decision: security and privacy

- No secrets in Git: a .env file locally (listed in .gitignore) and SSM Parameter Store in AWS; a secret scanner runs in CI.
- Least privilege: the server's IAM role can read only its own parameters; the GitHub deploy role can only push to its bucket, refresh CloudFront and send deploy commands.
- Input limits: maximum viewport size, maximum track length, maximum WebSocket message size, and a request rate limit per client address.
- Dependency and image scanning in CI (Dependabot and a container scanner).
- Data use: credit OpenSky, follow its terms, do not publish raw data dumps (only small test samples), and offer no feature that follows a named person.

## Decision: repository layout

```
skystream/
  README.md                  pitch, demo GIF, architecture, measured results, how to run
  docs/adr/                  one short decision record per decision in this tab
  docs/architecture.md       diagram and the life of one report
  schemas/position.v1.json   the event contract shared by Python and Java
  schemas/samples/           sample events used by contract tests in both languages
  ingest/                    Python services: collector, db-writer, state-cache,
                             detectors, alert-writer, replay tool
  api/                       Java 25 + Spring Boot 4.2 (Gradle)
  web/                       React + TypeScript + Vite + MapLibre
  db/migrations/             SQL migrations (schema, hypertable, policies)
  infra/terraform/           AWS network, server, CloudFront, S3, IAM, scheduler, budget
  deploy/compose.yaml        Docker Compose for local and server
  loadtest/                  k6 scripts and the replay settings used for each result
  .github/workflows/         CI and deploy pipelines
```

One repository (a monorepo) keeps the schema, the services and the infrastructure changing together in one pull request; separate repositories would make sense with separate teams.

## Decision: testing strategy

- Unit tests: every detector rule against short hand-built and recorded report sequences, including out-of-order, duplicate and missing-field cases; unit conversions with property-based tests (Hypothesis generates many random inputs and checks that converting there and back returns the original).
- Synthetic tracks: a small generator that creates a clean go-around, holding pattern and rapid descent, because real examples at 60-second spacing are rare and coarse.
- Contract tests: Python and Java both validate the shared sample events against the JSON Schema.
- Integration tests: Testcontainers starts real Kafka, Redis and TimescaleDB for the Java tests; the Python tests run against the Docker Compose stack.
- End-to-end: Playwright opens the page, checks that aircraft appear and an injected alert is announced, and runs axe accessibility checks.
- Resilience tests: during a replay, stop and restart each service and then check that the database holds exactly the expected number of rows and alerts (no losses, no duplicates).
- Load tests: the replay tool plus k6, results committed with the settings used.

## How AI is used, and how its work is checked

- The design decisions in this tab are hers; Claude Code implements them one milestone at a time from prompts in the build tab.
- Every milestone ends with tests she can run and read, a short decision record in docs/adr, and a review in which she asks Claude to explain any code she cannot explain herself.
- Commits are small and described in her own words; the README says plainly that Claude Code was used and how the work was verified.

## What would change at production scale

- Three Kafka brokers with replication; Kafka Streams or Flink for detectors with persistent state.
- Managed database and cache with replicas and automatic failover; older history in S3.
- Several API instances behind a load balancer that supports WebSockets, with the fan-out in a dedicated service.
- Licensed, cross-checked data from several providers; spoofing checks.
- Alert rules reviewed by domain experts, measured precision and recall per rule, and on-call alerting for the system itself.
- HTTPS all the way to the servers, a web application firewall, and audit logging.

## Decision records to create in the repository

Each becomes a short file in docs/adr with four parts: context, decision, alternatives, consequences.

- ADR-001 Pluggable source adapters and OpenSky two-tier polling on a credit budget
- ADR-002 JSON event contract with units in field names and two timestamps
- ADR-003 Apache Kafka 4 as the event log; topic, key and partition choices
- ADR-004 At-least-once processing with idempotent writes and stable alert IDs
- ADR-005 Plain Python asyncio consumers instead of a stream-processing framework
- ADR-006 Rule-based detectors with per-aircraft state machines
- ADR-007 TimescaleDB schema, chunk size, compression and retention
- ADR-008 Redis data structures, expiry-based caching and stampede protection
- ADR-009 Java 25 and Spring Boot 4.2 with virtual threads and JdbcClient
- ADR-010 WebSocket protocol, 250 ms conflated deltas and backpressure
- ADR-011 Front-end rendering, data store and accessible table
- ADR-012 No cloud deployment (replaces the planned EC2 server behind CloudFront)
- ADR-013 How latency, throughput and cache results are measured
