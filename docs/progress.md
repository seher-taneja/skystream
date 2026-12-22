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

## Next
- Seher: create the OpenSky API client, put OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET in .env
  (never in chat), then `cd ingest && pip install -e ".[dev]" && ruff format . && ruff check .
  && mypy && pytest`; commit, push, check CI.
- Live check (optional, before 2b): run the two curl commands (token, small-box /states/all).
- Milestone 2b: cleaning, Kafka publishing, metrics, Dockerfile (plan first).
- Seher: commit/push the cache bump; run `terraform init` in infra/terraform and commit
  .terraform.lock.hcl.
- Seher: commit web/package.json and web/package-lock.json (generated; lint, typecheck, test pass locally).
- Create the GitHub repo, push, and report the CI result (fix whatever fails).
- Then milestone 1 (next prompt).

## Open questions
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
