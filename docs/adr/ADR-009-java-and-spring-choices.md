# ADR-009: Java and Spring choices (first half: the read API)

Status: accepted (second half, WebSocket, is written in Milestone 7).

## Context

The API is the project's Java service (Java 25, Spring Boot 4.2.1, Gradle). Milestone 6a builds
the read endpoints; caching (6b) and the full test suite (6c) follow.

## Decisions

- **Spring MVC with virtual threads** (`spring.threads.virtual.enabled`), blocking JDBC and Redis
  calls, no reactive code. Java 24 and later no longer pin a virtual thread inside `synchronized`.
- **JdbcClient, not JPA.** The queries are small time-series SQL statements; the writes happen in
  Python. No mapping layer, no hidden queries.
- **Records that match the JSON Schema.** `Position` and `Alert` are written once, with the checks
  of `schemas/*.json` in the constructor (`Contract`), so a record that exists is valid. They are
  also the response bodies of `/aircraft/{icao24}`, `/search` and `/alerts`.
- **Contract test** (`ContractTest`): every file in `schemas/samples` must be accepted or refused by
  the records exactly as the Python side does. Jackson turns the text "3200" into the number 3200,
  which the schema forbids, so for `alt_baro_ft` and `on_ground` the test also checks the JSON type.
  Jackson 3 also ignores unknown fields by default (the schema forbids them), so the test checks
  field names against the schema list; reading Kafka events strictly is a Milestone 7 concern.
- **Limits in one place** (`InputRules`, values in `ApiProperties`, changeable by environment
  variable): box at most 10 by 10 degrees, track 1 to 120 minutes (default 30), at most 5,000
  aircraft per box, 5,000 track points, 200 alerts, 50 search results. Everything else is refused
  with HTTP 400 as Problem Details (RFC 9457).
- **Errors:** `ProblemExceptionHandler` (400 invalid request, 404 not found, 503 when Redis or the
  database fails). Spring's own errors (missing parameter, unknown URL) are Problem Details too.
- **Pins:** JUnit 6.1.3 and AssertJ 3.27.7 from docs/versions.md override the Spring Boot defaults;
  springdoc 3.3.1 for the OpenAPI page at `/swagger-ui.html` (JSON at `/v3/api-docs`).

## Rules the design did not spell out (chosen in 6a, change if you disagree)

- **Callsign search** has no Redis index in the design. It reads `aircraft:seen` (all live
  aircraft) and the `callsign` field of each hash in one pipelined round trip: fine for about
  10,000 aircraft; Milestone 9 measures it, and a callsign index would be a design change.
- **Airport board** = the newest report of each aircraft in the last 10 minutes within 30 nm of the
  airport. Arriving: descending 300 ft/min or more and at most 10,000 ft above the field.
  Departing: climbing 300 ft/min or more, same height limit. On the ground within 3 nm: listed
  separately. Everything else (overhead traffic, no vertical rate) is not listed. Needs the
  `airports` table to be filled (no loader exists yet; open item in progress.md).
- **Alert status filter:** `open` (default) means not yet closed, so alerts whose status is `open`
  or `updated`; `closed`; or `all`.
- **GEOSEARCH box:** measured in kilometres at the box centre, then filtered exactly by latitude
  and longitude. A box across the 180th meridian is refused.

## Consequences

- Spring Boot 4 renamed starters and moved to Jackson 3 (`tools.jackson`); only the annotations
  (`com.fasterxml.jackson.annotation`) keep their old package.
- The board rule is an approximation (a 10-minute window, no schedule data); it is labelled as
  derived from positions, not from flight plans.

## Tests (Milestone 6c)

- **Unit tests** (plain JUnit and AssertJ, no Spring): box parsing, input rules, board rule, Redis
  hash reading, jitter, single flight, circuit breaker, cache-aside with a fake store.
- **Web-layer tests** (`ApiWebTest`): the real controllers, services and error handler with
  in-memory stores, through MockMvc in standalone mode. Chosen over `@WebMvcTest` because Spring
  Boot 4 moved the test annotations into new modules, and this needs only spring-test.
- **Integration tests** (`ApiIntegrationTest`, `ApiCacheOffIntegrationTest`,
  `ApiRedisOutageIntegrationTest`): the whole application against real Redis 8.12.2 and
  TimescaleDB (the compose images) started by Testcontainers core. The database gets the
  repository's own migration files (the fifth, a continuous aggregate, is skipped because it cannot
  run inside a transaction and the API does not use it). The outage test freezes its own Redis with
  Docker "pause" and checks: history endpoints still answer from the database, the breaker opens,
  live endpoints give 503 Problem Details, and caching resumes after Redis returns.
- **Kafka** is not started in these tests: the API has no Kafka listener until Milestone 7.
- Pins: Testcontainers 2.0.5, JUnit 6.1.3, AssertJ 3.27.7 (docs/versions.md).
