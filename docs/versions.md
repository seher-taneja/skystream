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
| redis-py (`redis`) | 8.1.0 | 2026-11-21 | https://pypi.org/project/redis/ | read from a possibly stale page copy; Python 3.14 listed; confirm at first install |
| Java (Eclipse Temurin 25 LTS) | 25.0.5.1+2 | 2026-11-18 | https://endoflife.date/eclipse-temurin | confirmed; Docker tag not checked |
| Spring Boot | 4.2.1 | 2026-12-17 | https://endoflife.date/spring-boot | confirmed |
| Gradle | 9.9.4 | 2026-12-10 | https://endoflife.date/gradle | confirmed; Boot 4.2 minimum Gradle not checked |
| Node.js (LTS, Krypton line) | 24.24.0 | 2026-12-07 | https://nodejs.org/en/about/previous-releases | confirmed |
| React | 19.3.1 | 2026-10-14 | https://endoflife.date/react | confirmed |
| Vite | 8.3.7 | 2026-11-09 | https://registry.npmjs.org/vite | confirmed 2026-12-31; was 8.3.5, which has a critical flaw in the dev server (GHSA-p4f5-76q4-ffq7, 8.3.0 to 8.3.6) |
| TypeScript | 6.0.3 | 2026 | installed via npm on 2026-12-21; see compatibility notes | confirmed (works with typescript-eslint 8.77.0) |
| MapLibre GL JS | 6.16.0 | 2026-10-25 | https://registry.npmjs.org/maplibre-gl | installed 2026-12-31, no known flaws; 6.23.1 is newer |
| Apache Kafka | 4.4.0 | 2026-10-22 | https://kafka.apache.org/community/downloads/ | confirmed; image arm64 confirmed, amd64 open |
| PostgreSQL 18 + TimescaleDB | PG 18.7, TimescaleDB 2.32.3 | PG 2026-11-09 | https://hub.docker.com/r/timescale/timescaledb-ha/tags?name=pg18 and https://endoflife.date/postgresql | confirmed |
| Redis | 8.12.2 | 2026-12-08 | https://endoflife.date/redis | confirmed; image arm64 confirmed, amd64 open |
| springdoc-openapi (api) | 3.3.1 | 2026-12 | https://github.com/springdoc/springdoc-openapi/releases | built for Spring Boot 4.2.x per the release page; read from a stored page copy, confirm at first build |
| Testcontainers (Java) | 2.0.5 | 2026-04 | https://github.com/testcontainers/testcontainers-java/releases/latest | stale (Nov) |
| k6 | 2.3.0 | 2026-09-21 | https://github.com/grafana/k6/releases/latest | stale (Nov) |
| Terraform | 1.17.3 | 2026-12-02 | https://endoflife.date/terraform | confirmed |
| Terraform AWS provider | 6.70.0 | 2026-10-21 | https://github.com/hashicorp/terraform-provider-aws/releases/latest | stale (Oct) |

## Docker images (arm64 for the Mac, amd64 for the server)

| Service | Image tag | Multi-arch |
|---|---|---|
| TimescaleDB | `timescale/timescaledb-ha:pg18.7-ts2.32.3` | arm64 confirmed on the Mac; amd64 listed on Docker Hub |
| Kafka | `apache/kafka:4.4.0` | arm64 confirmed (pulled and healthy on an Apple Silicon Mac, 2026-12-21); amd64 open |
| Redis | `redis:8.12.2` | arm64 confirmed (same run); amd64 open |

## CI tooling (added with task 0c)

| Tool | Pin | Source checked | Status |
|---|---|---|---|
| ruff | 0.17.8 (2026-12-17) | https://pypi.org/project/ruff/ | confirmed |
| mypy | 2.5.0 (2026-12-16) | https://pypi.org/project/mypy/ | stale (Dec 18) |
| pytest | 9.2.0 (2026-10-27) | https://pypi.org/project/pytest/ | confirmed |
| JUnit Jupiter / Platform | 6.1.3 | https://repo1.maven.org/maven2/org/junit/jupiter/junit-jupiter/maven-metadata.xml | confirmed (latest GA; 6.2.0-M1 is a milestone) |
| AssertJ | 3.27.7 | https://repo1.maven.org/maven2/org/assertj/assertj-core/maven-metadata.xml | confirmed (4.0.0-M1 is a milestone) |
| Gitleaks (Docker image) | v8.30.1 (2026-03-21) | https://github.com/gitleaks/gitleaks/releases/latest | stale (Dec 14) |
| actions/checkout | v7 (7.0.1) | https://github.com/actions/checkout/releases/latest | stale (Oct) |
| actions/setup-python | v7 (7.1.0) | https://github.com/actions/setup-python/releases/latest | stale (Oct) |
| actions/setup-java | v6 (6.1.0) | https://github.com/actions/setup-java/releases/latest | stale (Oct) |
| actions/setup-node | v7 (7.1.0) | https://github.com/actions/setup-node/releases/latest | stale (Oct) |
| gradle/actions | v6 (6.4.0) | https://github.com/gradle/actions/releases/latest | stale (Oct) |
| hashicorp/setup-terraform | v4 (4.0.1) | https://github.com/hashicorp/setup-terraform/releases/latest | stale (Oct) |
| httpx (runtime, ingest) | 0.29.0 (2026-11-26) | https://pypi.org/project/httpx/ | confirmed; Python 3.14 listed |
| prometheus-client (runtime, ingest) | 0.26.0 | https://pypi.org/project/prometheus-client/ | Python 3.14 listed; found by search, not yet installed anywhere (CI will show) |
| dbmate (migrations) | 2.37.0 (release dated 18 Oct, from a copy retrieved 2026-10-31) | https://github.com/amacneil/dbmate/releases | stale copy; image ghcr.io/amacneil/dbmate:2.37.0 not yet pulled |
| python Docker image | python:3.14.11-slim | https://hub.docker.com/_/python | tag not verified until first `docker build` |
| jsonschema (runtime, ingest) | 4.26.0 (2026-01-07) | https://pypi.org/project/jsonschema/ | stale (Dec 18); Python 3.14 listed |
| hypothesis (dev, ingest) | 6.177.2 (2026-12-22) | https://pypi.org/project/hypothesis/ | confirmed; Python 3.14 listed |
| actions/cache | v6 (6.1.0) | https://github.com/actions/cache/releases/latest | confirmed 2026-12-22 (v4 gave a Node 20 deprecation warning) |

Actions are pinned to a major tag, not a commit SHA. Web tools (vitest, eslint,
typescript-eslint) are pinned exactly by `web/package-lock.json`, once it is generated.

## Web tooling (added with Milestone 8, all from registry.npmjs.org on 2026-12-31)

| Tool | Pin | Used for |
|---|---|---|
| @vitejs/plugin-react | 6.4.0 | React in Vite |
| @playwright/test | 1.66.1 | browser tests |
| @axe-core/playwright | 4.14.1 | accessibility checks |
| eslint-plugin-react-hooks | 7.1.1 | lint rules for React |
| @types/react, react-dom, node, geojson | in web/package-lock.json | types |

## Images added with Milestone 9 (seen on Docker Hub 2026-12-31, arm64 and amd64)

| Image | Used for |
|---|---|
| `eclipse-temurin:25.0.5.1_2-jre-noble` | runs the API (api/Dockerfile) |
| `grafana/k6:2.3.0` | simulated users (loadtest/compose.yaml) |

## Compatibility notes

- **TypeScript 6.0.3, not 7.0.2.** typescript-eslint 8.77.0 (peer range <6.1.0) does not
  install with 7.0.2. Web dev tools as installed: eslint 10.17.0, @eslint/js 10.0.1,
  typescript-eslint 8.77.0, vitest 5.1.2 (exact, in web/package-lock.json).

- **Python 3.14, not 3.15.** Python 3.15.3 is released, but asyncpg 0.32.0 lists Python
  up to 3.14. aiokafka 0.15.0 lists 3.11 to 3.15. Revisit when asyncpg adds 3.15.
- **Java 25 with Spring Boot 4.2.1.** endoflife.date lists Java 17 to 27 as supported.
- **Node 24, not 26.** Node 26 (v26.15.1) is also LTS. Node 24 chosen for wider tooling
  support. Revisit if a dependency requires 26.
- **Kafka 4.4.0** is the newest line (two months old). 4.3.2 is the fallback.

## Open items (check before first use)

0. Python dependencies besides the ones pinned above (anyio and httpx's own dependencies) are
   not locked: there is no Python lockfile yet. anyio's pytest plugin runs the async tests.

1. (Resolved 2026-12-21) TypeScript 7.0.2 rejected: typescript-eslint 8.77.0 requires
   TypeScript >=4.8.4 <6.1.0, so TypeScript 6.0.3 is pinned. Revisit TypeScript 7 when
   typescript-eslint supports it.
2. Confirm amd64 for all three images on the server (arm64 was confirmed locally).
3. Re-check the "stale" rows above (newer patches may exist).
4. Confirm the minimum Gradle version for Spring Boot 4.2.1 and the Temurin Docker tag.
5. docs/design.md says Spring Boot 4.2 was released on November 19, 2026. endoflife.date
   says November 30. Not changed (design is the source of truth); needs your decision.
