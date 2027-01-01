# SkyStream

[![ci](https://github.com/seher-taneja/skystream/actions/workflows/ci.yml/badge.svg)](https://github.com/seher-taneja/skystream/actions/workflows/ci.yml)

**A live map of about 10,000 aircraft worldwide that raises safety alerts.** SkyStream collects public position
reports, streams them through Kafka into a time-series database and a live cache, and watches every aircraft for
emergency codes, rapid descents, go-arounds and holding patterns. A Java API pushes changes to the browser,
95% of them within a second. The map has an equal for people who cannot use one: a sortable table and alerts
that screen readers announce.

<!-- After recording the demo (20 seconds), save it as docs/images/demo.gif and remove these comment marks:
![SkyStream: aircraft moving over Texas, an alert, and the table](docs/images/demo.gif)
-->

It runs on one computer with Docker Compose. It is not hosted online ([why](docs/adr/ADR-012-no-cloud-deployment.md)).

> A learning project. Not for flight planning, operations or safety decisions: the data comes from volunteers
> and has gaps.

## How it works

```mermaid
flowchart LR
    sky[OpenSky API] --> col[Collector<br/>Python]
    rec[Recorded files] --> col
    col --> pos[[Kafka<br/>positions.v1]]
    pos --> dbw[db-writer] --> ts[(TimescaleDB<br/>history)]
    pos --> sc[state-cache] --> red[(Redis<br/>latest state)]
    pos --> det[Detectors] --> al[[Kafka<br/>alerts.v1]] --> aw[alert-writer] --> ts
    pos --> api[API<br/>Java, Spring Boot]
    al --> api
    ts --> api
    red --> api
    api -- WebSocket, REST --> web[Browser<br/>React, MapLibre]
```

Four things worth a look:

- **No lost data, no duplicates.** Consumers commit to Kafka only after their work is stored, and every write can
  safely happen twice. Tested by killing eight services in turn ([ADR-004](docs/adr/ADR-004-delivery-guarantees.md)).
- **Slow browsers cannot slow the others.** Each browser gets the newest state of what changed in its view, four
  times a second. Old positions are skipped, alerts never are
  ([ADR-010](docs/adr/ADR-010-websocket-protocol-and-backpressure.md)).
- **Rules, not machine learning, for alerts**, each tested with synthetic flights and tuned on recorded ones. On five
  recorded hours, go-around alerts went from 1,293 to 8 after looking at what the false ones had in common
  ([ADR-006](docs/adr/ADR-006-rule-based-detectors.md)). Those 8 are not yet checked by hand.
- **The same information without the map**, checked with axe in CI ([ADR-011](docs/adr/ADR-011-web-page.md)).

More: [the life of one report](docs/architecture.md), [the full design](docs/design.md),
[all decisions](docs/adr/).

## Measured results

Measured on 31 December 2026 on an Apple M4, with SkyStream and the load generators sharing the machine. Recorded
traffic was replayed at up to 50 times its real speed. [Full results](loadtest/results/20261231T2016-f5f21eb-all.md),
[how it was measured](loadtest/README.md).

| Question | Result |
|---|---|
| How fresh is the map? | 95% of reports arrive within **0.92 s** of SkyStream receiving them at 10x speed, 0.79 s at normal speed |
| How much can it take? | **816 reports a second** on average (10x), arriving in bursts of about 10,000, with every consumer keeping up |
| What breaks first? | The detectors, at 20x (1,619 a second): they reach their memory limit and fall behind |
| Does the cache help? | Airport boards: p95 **78 ms to 29 ms**, median 40 ms to 2 ms, 78.5% served from Redis. Flight tracks: no gain |
| Is anything lost? | Eight services killed in turn during a 10x replay: **204,780 positions and 19 alerts, none lost, none twice** |

The delays start when SkyStream receives a report. The source itself is asked once a minute for Texas and every
150 seconds for the world, so an aircraft's position can be a few minutes old.

## Run it

You need Docker Desktop, Java 25, Gradle, Node 24 and a free [OpenSky account](https://opensky-network.org).

```
make setup    # creates .env and downloads the airport data
make start    # builds and starts everything
make web      # the page: http://localhost:5173
```

After `make setup`, put your OpenSky API client ID and secret into `.env`. The first aircraft appear within about
three minutes. `make down` stops everything and keeps the data. The API is described at
http://localhost:8080/swagger-ui.html.

## What would change in production

- Three Kafka brokers with replication, and managed Redis and database services with standbys. Here one machine is a
  single point of failure.
- Several copies of each consumer. The topics are already split by aircraft, so copies can share the work.
- Detector state kept in Kafka Streams or Flink, instead of in memory and rebuilt from the last 15 minutes.
- A licensed data feed: more complete, and faster than one snapshot a minute.
- Accounts and rate limits on the API, and alerts from the metrics that every service already reports.

## How AI was used

[Claude Code](https://claude.com/product/claude-code) wrote most of the code, tests and documentation in this
repository, one milestone at a time, from the design in [docs/design.md](docs/design.md). The work was checked by:

- automated tests for every part, run on GitHub for each push, including real Kafka, Redis and database containers
- running it on live traffic, which showed the false go-around alerts that led to a changed rule
- load and failure tests, which found a real bug: the services' retry code had passing tests but never ran
  ([ADR-013](docs/adr/ADR-013-how-results-are-measured.md))

[docs/progress.md](docs/progress.md) records what was done and what was not checked.

## Data and credits

- Aircraft positions: [The OpenSky Network](https://opensky-network.org), for research and non-commercial use under its
  [terms](https://opensky-network.org/about/terms-of-use). Matthias Schäfer, Martin Strohmeier, Vincent Lenders, Ivan
  Martinovic and Matthias Wilhelm. "Bringing Up OpenSky: A Large-scale ADS-B Sensor Network for Research." IPSN 2014.
- Airports and runways: [OurAirports](https://ourairports.com/data/), public domain.
- Map: [OpenFreeMap](https://openfreemap.org), © [OpenMapTiles](https://www.openmaptiles.org), data ©
  [OpenStreetMap](https://www.openstreetmap.org/copyright) contributors.

Recorded traffic is not published here. Aircraft positions are public broadcasts, but some owners ask not to be
tracked, so please do not use this project to follow a person.
