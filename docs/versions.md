# Pinned versions

Checked on 2026-12-21. Use exactly these versions. Change one only after checking its
official page again and recording the new date and link here.

Status: **confirmed** = read from the source below within a day of the check date.
**stale** = the page copy was older than the check date (month shown), so a newer patch
may exist; re-check before the first install. **open** = not yet confirmed (see Open items).

| Component | Pin | Released | Source checked | Status |
|---|---|---|---|---|
| Python | 3.14.11 | 2026-12-08 | https://www.python.org/downloads/ | confirmed |
| aiokafka | 0.15.0 | 2026-10-28 | https://pypi.org/project/aiokafka/ | confirmed |
| asyncpg | 0.32.0 | 2026-10-06 | https://pypi.org/project/asyncpg/ | confirmed |
| Java (Eclipse Temurin 25 LTS) | 25.0.5.1+2 | 2026-11-18 | https://endoflife.date/eclipse-temurin | confirmed; Docker tag not checked |
| Spring Boot | 4.2.1 | 2026-12-17 | https://endoflife.date/spring-boot | confirmed |
| Gradle | 9.9.4 | 2026-12-10 | https://endoflife.date/gradle | confirmed; Boot 4.2 minimum Gradle not checked |
| Node.js (LTS, Krypton line) | 24.24.0 | 2026-12-07 | https://nodejs.org/en/about/previous-releases | confirmed |
| React | 19.3.1 | 2026-10-14 | https://endoflife.date/react | confirmed |
| Vite | 8.3.5 | 2026-10 | https://github.com/vitejs/vite/releases/latest | stale (Oct) |
| TypeScript | 7.0.2 | 2026-08 | https://github.com/microsoft/TypeScript/releases/latest | stale (Oct); tooling support open |
| MapLibre GL JS | 6.16.0 | 2026-10-25 | https://github.com/maplibre/maplibre-gl-js/releases/latest | stale (Oct) |
| Apache Kafka | 4.4.0 | 2026-10-22 | https://kafka.apache.org/community/downloads/ | confirmed; image arm64 open |
| PostgreSQL 18 + TimescaleDB | PG 18.7, TimescaleDB 2.32.3 | PG 2026-11-09 | https://hub.docker.com/r/timescale/timescaledb-ha/tags?name=pg18 and https://endoflife.date/postgresql | confirmed |
| Redis | 8.12.2 | 2026-12-08 | https://endoflife.date/redis | confirmed; image arm64 open |
| Testcontainers (Java) | 2.0.5 | 2026-04 | https://github.com/testcontainers/testcontainers-java/releases/latest | stale (Nov) |
| k6 | 2.3.0 | 2026-09-21 | https://github.com/grafana/k6/releases/latest | stale (Nov) |
| Terraform | 1.17.3 | 2026-12-02 | https://endoflife.date/terraform | confirmed |
| Terraform AWS provider | 6.70.0 | 2026-10-21 | https://github.com/hashicorp/terraform-provider-aws/releases/latest | stale (Oct) |

## Docker images (arm64 for the Mac, amd64 for the server)

| Service | Image tag | Multi-arch |
|---|---|---|
| TimescaleDB | `timescale/timescaledb-ha:pg18.7-ts2.32.3` | yes, amd64 and arm64 listed on Docker Hub |
| Kafka | `apache/kafka:4.4.0` | open: not yet confirmed |
| Redis | `redis:8.12.2` | open: not yet confirmed |

## Compatibility notes

- **Python 3.14, not 3.15.** Python 3.15.3 is released, but asyncpg 0.32.0 lists Python
  up to 3.14. aiokafka 0.15.0 lists 3.11 to 3.15. Revisit when asyncpg adds 3.15.
- **Java 25 with Spring Boot 4.2.1.** endoflife.date lists Java 17 to 27 as supported.
- **Node 24, not 26.** Node 26 (v26.15.1) is also LTS. Node 24 chosen for wider tooling
  support. Revisit if a dependency requires 26.
- **Kafka 4.4.0** is the newest line (two months old). 4.3.2 is the fallback.

## Open items (check before first use)

1. TypeScript 7.0.2: confirm that typescript-eslint, Vite and Vitest versions we pick
   support it. If not, pin the latest 6.x and record why.
2. Confirm arm64 manifests for `apache/kafka:4.4.0` and `redis:8.12.2`.
3. Re-check the "stale" rows above (newer patches may exist).
4. Confirm the minimum Gradle version for Spring Boot 4.2.1 and the Temurin Docker tag.
5. docs/design.md says Spring Boot 4.2 was released on November 19, 2026. endoflife.date
   says November 30. Not changed (design is the source of truth); needs your decision.
