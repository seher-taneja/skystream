# ADR-013: how latency, throughput and cache results are measured

Status: proposed (Milestone 9 tools written; accept after Seher's own run)
Date: 2026-12-31

## Context

Every number on the CV must be measured, repeatable and explained. docs/design.md ("measuring the numbers
on the CV") says what to measure. This record says how the tools avoid fooling us.

## Decision

- **One command** (`loadtest/run.py`), plain Python, starts an empty copy of the stack, measures and writes
  the settings, commit, machine and results together into `loadtest/results/`.
- **A separate Docker project** with its own volumes. Real data is never touched, and each test starts from
  the same state. The API runs in a container with its memory limit, as it will on the server.
- **Percentiles from histograms.** The API's histogram is read before and after a run and subtracted.
  Averages hide slow requests, and percentiles of several runs cannot be averaged.
- **Two views of the delay**: the API's (received to sent) and the client's (received to arrived). k6 runs on
  the same machine, so its clock needs no correction; browsers correct theirs with pings (ADR-011).
- **Fixed schedules** for requests and for the replay, against coordinated omission (loadtest/README.md).
- **Cache on and off, each on a fresh stack with the same data.** The first version compared both on one stack;
  the second run then had more rows to read per airport board, and the cache looked slower than no cache.
- **Kafka is the truth for the resilience test.** Expected rows and alerts are computed from the topic, not from
  counters of the services under test.

## What the tools found while being built

- **Retries that never ran.** Killing the database crashed the db-writer, although its retry code had tests.
  `python -m skystream_ingest.db_writer` loads that file as `__main__`, and `pg_store.py` loads it again under
  its own name, so there were two different `StoreUnavailable` classes and the `except` caught the wrong one.
  The state cache and the detectors had the same fault. Docker's restart policy hid it. Fixed by starting the
  imported copy; `tests/test_run_as_module.py` guards it.
- **A replay slower than its name.** The tool waited the recorded gap after each poll and did not subtract its
  own working time, so "10x" was less. Every poll now has a due time counted from the start.

## Limits

- One machine runs everything, including the load generators.
- Replayed world snapshots arrive as bursts of about 10,000 reports. The p95 and p99 are mostly decided by how
  fast one burst passes through.
- The replay starts from the same recorded hours each time; other hours have other traffic.
- SIGKILL of a process is not the loss of a machine: data in the operating system's cache survives it.
