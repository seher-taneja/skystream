# Progress

## Done
- Repository folder created, git initialised (no remote yet).
- CLAUDE.md and docs/design.md (tab 3 "Technical decisions") added.
- Task 0a: docs/versions.md written (2026-12-21).
- Task 0b: skeleton (layout from design), .gitignore, .env.example, ADR template,
  deploy/compose.yaml (Kafka KRaft, Redis, TimescaleDB with health checks, volumes,
  memory limits), deploy/create-topics.sh, deploy/smoke-test.sh, Makefile.
  Checked here: shell syntax, YAML parses, memory limits 750/250/900 MB.
  Verified by Seher on the Mac (2026-12-21): `make up`, `make topics`, `make smoke` all pass:
  3 services healthy, 3 topics with correct partitions and retention.

- Task 0c written (not yet run on GitHub): .github/workflows/ci.yml with jobs python, java,
  web, terraform, compose, secrets; trivial scaffolds in ingest/, api/, web/, infra/terraform/.
  Claude could not run ruff, mypy, pytest, Gradle, npm or Terraform (no package network).

- CI run #1 on GitHub (commit 6092d69, 2026-12-22): all six jobs green (Python, Java, Web,
  Terraform, Compose file, Secret scan), 1 minute total. One warning: actions/cache@v4 uses
  Node 20; bumped to v6 (not yet re-run).

- Milestone 1 / Prompt 1a (written 2026-12-22, tests ran in Claude's workspace on Python 3.13):
  schemas/position.v1.json and alert.v1.json; 9 valid and 20 invalid position samples, 4 valid
  and 3 invalid alert samples; ingest package: units.py, timestamps.py, schema.py, events.py;
  ADR-002. 68 pytest tests pass, mypy --strict clean.
  CI run #4 (commit 2818fb1) green: ruff, mypy, pytest incl. Hypothesis on Python 3.14. Milestone 1 DONE.

- Milestone 2 / Prompt 2a written (2026-12-22): geo.py, config.py, clock.py, scheduler.py,
  http.py + httpx_client.py, sources.py, opensky.py (token, client, row conversion, source);
  fixtures; ADR-001. 133 tests pass in Claude's workspace (Python 3.13). NOT run by Claude:
  Hypothesis tests, ruff, the httpx wrapper tests (test_http_client.py), the live OpenSky API.

- Milestone 2 / Prompt 2b written (2026-12-22): cleaning.py (stale/duplicate and >1000 kt
  jump rules, counted by reason), publisher.py (bounded buffer: 120 s / 30,000 records, oldest
  dropped and counted), kafka_sink.py (aiokafka, idempotent, acks=all, linger 20 ms),
  metrics.py (prometheus-client), observability.py (/metrics and /healthz on asyncio),
  collector.py (SIGTERM-safe), ingest/Dockerfile, .dockerignore, `collector` service in
  deploy/compose.yaml (profile `collector`), Kafka 4.4.0 service container + integration
  test in CI. 173 tests pass in Claude's workspace (Python 3.13; Hypothesis replaced by a
  random-case stand-in there). NOT run by Claude: ruff, real Hypothesis, test_metrics.py,
  test_kafka_integration.py (needs aiokafka and Kafka), docker build, live OpenSky.

- 2b verified live by Seher (2026-12-23): collector in Docker polled OpenSky, published ~8,800
  reports to positions.v1 (keys and JSON as designed), /healthz ok, /metrics showed counts, 0 Kafka
  errors, credits remaining 3,901. First run crashed in a restart loop (schema files unreadable
  by the non-root user); fixed with chmod in ingest/Dockerfile.

- 2b follow-ups requested by Seher (2026-12-23): (1) a callsign the contract cannot hold
  (not 1-8 of A-Z0-9 after strip/upper-case) is now set to missing and the position is kept,
  counted as skystream_collector_reports_corrected_total{reason="callsign_discarded"}
  (this changes the design rule "drop invalid values" for callsigns only; design.md untouched,
  edit it if you want the rule written down); (2) an unexpected error while polling is logged
  with its traceback and retried after the normal back-off (outcome unexpected_error), and an
  unexpected error while handling a batch is logged, counted (skystream_collector_batch_errors_total)
  and skipped, so the service keeps running. 180 tests pass in Claude's workspace.

- Milestone 2 / Prompt 2c written (2026-12-23): recorded.py (tolerant reader), recorder.py
  (hourly gzipped JSON lines positions-YYYY-MM-DDTHH.jsonl.gz, appended and flushed per batch),
  replay.py (ReplaySource + CLI `python -m skystream_ingest.replay --speed N files...`),
  RECORD_DIR setting, recorder_errors metric, compose mount ./data/recorded. 199 tests pass in
  Claude's workspace. Choices (mine): events recorded after cleaning; replay does not clean again
  (at speed above 1 apparent motion would trip the 1000 kt jump rule); replay publishes with
  source "replay", fresh t_received, and t_position = now minus the recorded report age.

- Milestone 3 / Prompt 3a written (2026-12-23, NOT run yet): dbmate chosen by Seher. Migrations
  20261223000001..05 in db/migrations/ (extension, positions hypertable with columnstore and
  retention policies, alerts, airports and runways, per-minute continuous aggregate), `migrate`
  one-shot service in deploy/compose.yaml (dbmate 2.37.0), `make migrate`, `make migrate-status`,
  `make schema-check` (db/check-schema.sh), CI job "Database migrations" (applies, rolls back all,
  re-applies, checks schema incl. idempotent insert and a compressed chunk), ADR-007.
  Claude could not run Docker, psql or dbmate: SQL syntax and TimescaleDB calls are checked
  against the current docs only.

- Milestone 3 / Prompt 3b written (2026-12-23, tests run only in Claude's workspace): db_rows.py,
  db_writer.py (batching by 1,000 or 500 ms, insert then commit, dead letters, retry with
  backoff, row-by-row isolation of rejected rows), pg_store.py (asyncpg COPY into a temp table
  then INSERT ON CONFLICT DO NOTHING, counts new rows), kafka_io.py (consumer with manual commit,
  dead-letter producer), Prometheus metrics (batch size, insert seconds, rows inserted,
  duplicates, dead letters, lag), `db-writer` compose service (profiles writer / pipeline,
  metrics on 127.0.0.1:8001), CI python job now has a TimescaleDB service with migrations,
  integration test (same 500 events twice -> exactly 500 rows, plus one dead letter),
  `make explain-track`, ADR-004 (first half). 225 unit tests pass in Claude's workspace.
  NOT run by Claude: asyncpg, aiokafka consumer groups on Kafka 4.4, the integration test,
  ruff, mypy with the real libraries, Docker build.

- 3b verified live by Seher (2026-12-23): db-writer caught up on the Kafka backlog (353,251 rows in
  363 batches of about 1,000, mean insert about 8 ms, consumer lag 0 on all 6 partitions, 0
  retryable errors, 4,023 duplicates skipped by the unique key). `positions` held 364,296 rows,
  newest t_received seconds old.
  `make explain-track` (aircraft a3f085, 30-minute window): ChunkAppend over ONE chunk
  (_hyper_1_4_chunk), Index Scan using "4_positions_icao24_t_position_key",
  Index Cond (icao24 = 'a3f085' AND t_position > now() - 30 min), 38 rows,
  Buffers: shared hit=39, planning 0.181 ms, execution 0.062 ms.

- Milestone 4 / Prompt 4a written (2026-12-23, tests run only in Claude's workspace):
  redis_scripts.py (two Lua scripts: apply-if-newer and cleanup; both also tried by hand on a
  real redis-server 7.0 in Claude's workspace), retry.py, state_cache.py (decode, apply, then
  commit; cleanup task every 30 s; Redis outage retried), redis_store.py (redis-py asyncio,
  pipelined EVALSHA, reloads scripts after SCRIPT FLUSH), PrometheusStateMetrics (port 8002),
  `state-cache` compose service (profiles state / pipeline), Redis service container in CI,
  tests (fake store; real Redis, skipped unless REDIS_HOST is set), ADR-008 (first half).
  242 tests pass in Claude's workspace. NOT run by Claude: redis-py, aiokafka, prometheus-client,
  ruff, mypy with real libraries, Docker build, the real-Redis tests in CI.

- 4a verified: CI run #12 (commit cc095c2) green, including the real-Redis tests (run #11 failed
  only on a ruff UP047 style rule in retry.py, fixed).

- Milestone 5 / Prompt 5a written (2026-12-24, tests run only in Claude's workspace): the tests
  and synthetic tracks, no detector logic yet. alerts.py (Alert record, stable ID
  `kind.icao24.YYYYMMDDTHHMMSSZ`), airports.py (Airport, RunwayEnd, AirportIndex stub),
  detectors.py (DetectorEngine interface, every method raises NotImplementedError),
  tests/synthetic.py (track generator for go-around, holding, rapid descent, emergency squawk and
  normal flights at 1 s / 5 s / 60 s) and 107 tests in tests/test_detector_*.py. They are marked
  xfail(raises=NotImplementedError) so CI stays green; 5b removes the marks. In the workspace:
  106 xfailed (all with NotImplementedError), 1 xpassed (the alert-ID test).
  Go-around tests use 1 s and 5 s spacing only: the low point lasts a few seconds, so reports a
  minute apart can step over it.

- 5a verified: CI run #13 (commit 3e7a624) green.

- Milestone 5 / Prompt 5b written (2026-12-25, tests run only in Claude's workspace): the
  detectors. detectors.py (engine), rules.py (squawk, holding, go-around), rapid_descent.py
  (written by Claude, for Seher to review), alerts.py (AlertSlot lifecycle), airports.py (1-degree
  grid with neighbour lookup, OurAirports loader), tests/test_airports_loader.py with a small
  sample, ADR-006. The xfail marks are gone: 107 detector tests + 8 loader tests pass in Claude's
  workspace (357 in total, Python 3.13). Loaded the real OurAirports files on the Mac: 9,178
  airports, 22,592 runway ends, 0.3 s. NOT run by Claude: ruff, mypy on Python 3.14, CI.
  Not yet done: running the detectors on the recorded day and counting good and false alerts.

- 5b verified: CI run #14 (commit 5ae6356) green (ruff, mypy, pytest incl. the detector tests).

- Milestone 5 / Prompt 5c written (2026-12-25, tests run only in Claude's workspace): the
  detectors service (detector_service.py: positions.v1 -> engine -> alerts.v1, publish then
  commit, forgets aircraft by stream time, state-size and memory metrics on :8003),
  kafka_detect_io.py (consumer that rewinds 15 minutes on every partition assignment, alert
  producer), the alert-writer (alert_writer.py + pg_alert_store.py: upsert by alert_id that only
  moves forward, dead letters, :8004), detect_metrics.py, replay_alerts.py (offline replay of
  recorded files, review CSV and a --tally of your verdicts), compose services `detectors` and
  `alert-writer`, ADR-004 second half. Tests: fakes for both services, the upsert rule against a
  real database, and a real-Kafka test that restarts the detectors mid-flight (no alert lost or
  duplicated). 393 tests pass in Claude's workspace (Python 3.13). NOT run by Claude: aiokafka
  rebalance listener and offsets_for_times on Kafka 4.4, asyncpg upsert, the integration tests,
  Docker, ruff, mypy with the real libraries.

## Next
- Seher (4a): `cd ingest && pip install -e ".[dev]" && ruff check --fix . && ruff format . &&
  mypy && pytest` (also with `REDIS_HOST=localhost`), start the service, run the GEOSEARCH and
  metrics checks (see chat), `git add -A && git status`, commit, push; Claude reads CI.
- Seher (3b): run the checks and the integration test (see chat), start the pipeline, replay
  the recorded file twice, `make explain-track`, save its output in your build log.
- Seher (3a): `make up` (now also runs migrate), `make migrate-status`, `make schema-check`;
  commit with `git add -A`, push, Claude reads CI.
- Seher: run the checks, `mkdir -p data/recorded`, restart the collector so it records, leave it
  about 24 h (Mac awake), then replay a file with `--speed 10` to test.
- Seher (2b): `cd ingest && pip install -e ".[dev]" && ruff format . && ruff check . && mypy
  && pytest`; then `make up`, `KAFKA_BOOTSTRAP_SERVERS=localhost:9094 pytest
  tests/test_kafka_integration.py`; `git add -A`, commit, push; Claude checks CI.
- Milestone 2c: recorder (gzipped JSON lines per hour), file source, replay tool at 1x/5x/10x.
- Seher: create the OpenSky API client, put OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET in .env
  (never in chat), then `cd ingest && pip install -e ".[dev]" && ruff format . && ruff check .
  && mypy && pytest`; commit, push, check CI.
- Live check (optional, before 2b): run the two curl commands (token, small-box /states/all).
- Seher: commit/push the cache bump; run `terraform init` in infra/terraform and commit
  .terraform.lock.hcl.
- Seher: commit web/package.json and web/package-lock.json (generated; lint, typecheck, test pass locally).
- Create the GitHub repo, push, and report the CI result (fix whatever fails).
- Then milestone 1 (next prompt).

## Open questions
- 5c defaults chosen by Claude: rewind is always 15 minutes (not min with the committed offset);
  alerts are published again during the rewind (stable IDs + upsert make that harmless); alerts
  share the dead-letter topic positions.dlq; detectors get mem_limit 256m (not the 100m of the
  other services) because the history of ~10,000 aircraft may need it: read
  skystream_detectors_process_resident_memory_bytes and history_reports after a few hours and set
  the real limit; an "updated" record is published for every report of an open alert.
- 5b: airports loaded are large/medium/small airports with an elevation and an open paved runway
  end that has a position and a heading (9,178, not the design's "about 4,000"); holding keeps its
  own thinned track instead of the shared deque; go-around is silent for 5 minutes after a report
  on the ground; thresholds are the design's starting values, untuned.
- 5a choices by Claude, not in the design: holding counts turning in ONE direction (a weaving
  path is not a hold); a report with no squawk / vertical rate / track is "unknown" (skipped, does
  not confirm or clear); emergency-squawk t_start = first report with the code; go-around t_start
  = lowest report; "updated" is emitted on every report that continues an alert; alert ID format
  above; an aircraft forgotten after 6 min has its open alerts closed. Check these before 5b.
- 4a defaults chosen by Claude, not in the design: newest event time wins (equal = duplicate);
  reports older than the 6-minute expiry are skipped; the hash is replaced on each update except
  that the callsign is kept when a newer report has none; invalid messages are skipped and counted,
  not dead-lettered; a new consumer group starts at `latest`; Redis has no password (local only);
  cleanup every 30 s. redis-py 8.1.0 comes from a possibly stale page copy (see versions.md).
- 3b: db-writer gets the whole .env (including OpenSky secrets) through env_file; split the
  files later if that matters. The 30-minute track query used by `make explain-track` is my
  own version (tab 4 of the guide was not read): check it matches the design's query.
- 3b: dead-letter headers and the retry timings (1 s doubling to 30 s) are my defaults.
- 3a: dbmate image tag ghcr.io/amacneil/dbmate:2.37.0 comes from a release page copy dated
  2026-10-31 (may be stale); confirmed only when `docker compose run migrate` pulls it.
- 3a: continuous aggregate counts reports, not distinct aircraft (COUNT(DISTINCT) support in
  continuous aggregates unverified). source smallint values and the airports/runways columns are mine.
- 2b defaults chosen by Claude, not in the design: 3 consecutive jump drops reset the baseline;
  aircraft unseen for 30 min are forgotten; buffer limits 120 s / 30,000 records; collector
  health = a successful poll within 10 min; metrics names skystream_collector_*.
- aiokafka 0.15.0 against Kafka 4.4.0 is only proven once the CI integration test passes.
- Base image python:3.14.11-slim: tag existence is checked by the first `docker build`.
- OpenSky credit reset time is assumed 00:00 UTC (docs say only "Daily"); verify with the first
  day of logs and the account page (OPENSKY_CREDIT_RESET_UTC_HOUR).
- STATES_URL (https://opensky-network.org/api/states/all) not yet confirmed by a live call.
- Milestone 1 contract choices proposed by Claude, not in the design: alert.v1 field list,
  source and position_source value sets, which fields are required, schema bounds, strict
  additionalProperties=false. Confirm or change (see ADR-002).
- Schemas are read from the repo root; packaging them into the server image is for the
  deployment milestone. Java must also parse timestamps (30 Feb passes the pattern).
- Gradle wrapper not generated (CI uses pinned Gradle via setup-gradle). Add later.
- Leftover .gitkeep files in ingest/, api/, web/, infra/terraform/ (could not delete; harmless).
- GitHub remote not created yet (gh not installed on the Mac).
- positions.dlq settings (1 partition, 7 days) are my default, not in the design. Confirm.
- Resolved by first run: arm64 images, Kafka volume permissions, Timescale starts healthy.
- Still unchecked: that shared_buffers is really 512MB (run `docker compose -f
  deploy/compose.yaml exec timescaledb psql -U skystream -c 'SHOW shared_buffers;'`), and
  amd64 images (needs the server or CI).
- Other open items at the bottom of docs/versions.md.
- Design says Spring Boot 4.2 released Nov 19; endoflife.date says Nov 30.

### Detector tuning after first replay (5c follow-up)
- Replay of the recorded day: 2,313 alerts before tuning, 370 after (go-around 2,101 to 288,
  holding 168 to 40, rapid descent 2 to 0, squawk 42 unchanged). Review file: alerts-review.csv.
- Open: 9 squawk-7500 alerts in a day look implausible (review by hand); GA touch-and-goes still
  count as go-arounds; 60 s spacing can skip a go-around low point.
- Second tuning: go-around now ignores impossible altitude jumps; replay gives 317 alerts
  (go-around 288 to 235). alerts-review-judged.csv holds Claude's pre-judging (git-ignored).

### Milestone 6a: API project and read endpoints (written; CI result pending)
- api/: Spring Boot 4.2.1, Java 25, Gradle. Endpoints under /api/v1: aircraft (box), aircraft/{icao24},
  aircraft/{icao24}/track, airports/{icao}/board, alerts, search. OpenAPI at /swagger-ui.html.
- Tests: ContractTest (schemas/samples against the records), GeoBox, InputRules, BoardBuilder, HashMapper.
- Open questions: callsign search scans all live aircraft (no index in the design); board rule is my
  choice (ADR-009); the airports table has no loader yet, so boards return 404 until it is filled;
  springdoc 3.3.1 and the Prometheus dependency name are unconfirmed for Boot 4.2 until the first
  real build and run.

### Milestone 6a verified, 6b written (CI result pending)
- 6a: CI #18 green (after fixing the unknown-field check in the contract test: Jackson 3 ignores
  unknown fields by default).
- 6b: cache-aside for track and board (api/.../cache/), SingleFlight, CircuitBreaker, Jitter, metrics,
  `skystream.api.cache.enabled` switch. Unit tests: jitter range, 30 simultaneous callers cause one
  load, breaker states and timing, cache off never touches Redis, Redis failure falls back to the DB.
- Not yet tested against a real Redis: the Testcontainers tests in 6c do that.
- Open: breaker thresholds (5 failures / 10 s / open 15 s) are my defaults; measure in Milestone 9.

### Milestone 6b verified, 6c written (CI result pending)
- 6b: CI #19 green.
- 6c: web-layer tests (Problem Details for every bad input), Testcontainers integration tests against
  real Redis and TimescaleDB (cache miss then hit, cache off never touches Redis, Redis frozen
  mid-test falls back to the database, OpenAPI lists all six endpoints, alerts, board, live endpoints).
- Not run locally (no Docker or Spring downloads in my sandbox): expect fix rounds after the first CI run.
- Open: airports table still has no loader (boards need one for real data).
- 6c verified: CI #20 green on the first run (Java job 2 min, Testcontainers tests included). Milestone 6 done.

### Milestone 7 written: live updates over WebSocket (7a and 7b; CI result pending)
- api/.../live/: LiveMap (merge + 1-degree grid), LiveClient (conflation, alert queue), LiveHub
  (250 ms ticks), KafkaFeed (own consumer group per instance), LiveSocketHandler (/ws/live),
  metrics skystream_api_live_*. api/tools/ws-watch.mjs shows the messages. ADR-010.
- Tests: 28 new, all pass in Claude's workspace on Java 25 and Spring Boot 4.2.1 (with Gradle 8.14.9,
  not the pinned 9.9.4), including one with a real Kafka broker, Tomcat and a WebSocket. The 11
  Testcontainers tests could not run there (no Docker Hub): CI must show them.
- Also run there: the packaged API with a real Redis 7 and ws-watch, including Redis stopped.
- Added a 2 s Redis timeout (REDIS_TIMEOUT): the library default is 60 s, so a hanging Redis would
  have blocked requests for a minute.
- Next: Seher runs ws-watch against the live pipeline, reads ADR-010, then Milestone 8 (web page).
- Open: views are limited to 10 by 10 degrees, so Milestone 8 needs a rule for zooming out further;
  defaults to confirm: 100 waiting alerts, 10 s send limit, ping every 15 s.
- First CI run of 7 (commit a556e92): the Testcontainers tests passed; two failures, both in test code, fixed:
  (1) LiveHubTest ticked only once per step and could wait forever for a browser whose last flush had
  not quite ended (reproduced 4 times in 3,000 runs; 0 in 5,000 after the fix); (2) Gitleaks took the
  public example WebSocket key of RFC 6455 for a secret. The test now makes a random one, and
  .gitleaksignore lists the old commit, because the scan reads the whole history. CI result pending.

- Milestone 7 DONE in CI after the fix (reported green by Seher, 2026-12-31).

### Milestone 8 written: the web page (8a and 8b; CI result pending)
- web/: map, accessible table, alert log, announcements, reconnecting, clock offset and delay samples.
  ADR-011. API: round_trip_ms in pings, `filled` in deltas, `delays` messages and the histogram
  skystream_api_live_browser_delay (ADR-010 updated). New: `make pipeline`, `make api`, `make web`.
- Tests: 18 unit tests, 13 browser tests incl. axe at two widths, all pass in Claude's workspace (Node
  22, Chromium of a slightly older Playwright); CI uses Node 24 and the matching browser.
- Also run there once: the page against the real API, a real Kafka broker and Redis with 300 simulated
  aircraft. NOT seen by Claude: the real background map (tiles blocked there), live OpenSky data.
- Vite pinned to 8.3.7 instead of 8.3.5 because of a critical security flaw (versions.md).
- Next, Seher: `make up pipeline`, `make api`, `make web`, look at http://localhost:5173; try it with only
  the keyboard and with VoiceOver (Cmd+F5) and note what you fix; screenshots for the README; read ADR-011.
- Open: grey after 3 min, "Data delayed" after 4 min and the 40 s silence limit are Claude's defaults. The
  airports table still has no loader (airport boards are not used by the page).

- Milestone 8: CI green and the page works with live data (seen 2026-12-31). VoiceOver check still open.
- Go-around rule: airline flights only (Seher's decision). 1,293 to 8 alerts on five recorded hours, see
  ADR-006. 447 Python tests pass in Claude's workspace on 3.14 (25 need Kafka, Redis or a database: CI).
- Seher: `make pipeline`, close the alerts the old rule left open (command in the chat), then check the 8
  go-arounds by hand (icao24 and time): QTR4F 19:34, UAE20X 19:41, RPA4511 20:59, RPA4522 21:14,
  AAL1177 21:41, WMT3UN 21:44, DAL2357 22:19, AAL2293 22:54, all UTC on 2026-12-30.
- Open: an alert stays open in the database when its rule changes or the detectors are off for more than
  15 minutes. Emergency squawk (57) and holding (158) in the same five hours are not reviewed yet.
- Next: Milestone 9. Longest unbroken recording: 2026-12-30, 19 to 24 UTC (five hours).

### Milestone 9 tools written: load tests (9a and 9b); the measuring itself is Seher's
- loadtest/run.py (freshness, cache, resilience, quick), k6 script, README, ADR-013. ingest: verify_run.py
  (Kafka against the database), airports_db.py (fills the airports table, so boards work: `make pipeline`
  runs it), replay --duration-s and exact pacing. API image (api/Dockerfile) and an `api` compose service.
- Bug found and fixed: retries never ran in the db-writer, state-cache and detectors when started as
  services (two copies of the exception classes; ADR-013). Good interview story: write it in the build log.
- 467 Python tests pass in Claude's workspace. The tools ran there from start to end with a real Kafka, Redis,
  Postgres (without TimescaleDB), API and k6 as plain processes, NOT in Docker: the first `quick` run on the
  Mac is the first real test of the images and compose files. Numbers from that workspace (2 CPUs) mean
  nothing for the CV.
- Seen there: at 50x the state-cache fell behind first, and the detectors needed 294 MB (limit 256 MB).
- Next, Seher: `python3 loadtest/run.py quick`, then `all`; commit loadtest/results/; give the numbers to Dad.

- Milestone 9 DONE: measured on the Mac on 2026-12-31 (loadtest/results/20261231T2016-f5f21eb-all.md). Targets met:
  p95 under 1 s and no lasting lag at 10x, nothing lost. Target missed: 78.5% of cacheable reads from Redis, not 90%.
  At 20x the detectors reached 256 MB, stopped answering and were given their partitions again, which makes them
  re-read 15 minutes and fall further behind. Probably memory; the logs were gone. run.py did not flag it, because
  the container never restarted.

### Milestone 10 skipped (Seher's side decided 2027-01-01, ADR-012): no AWS, because of the cost

### Milestone 11 written: README.md, docs/architecture.md, `make setup` and `make start`
- NOT tried: the three README commands on a fresh clone. Do that once, ideally on a friend's computer.
- To do by hand: the 20-second demo (docs/images/demo.gif, then un-comment the line in README.md), VoiceOver, the 8
  go-arounds, the verdicts in alerts-review.csv, rereading rapid_descent.py.
