# Load tests

Everything here measures SkyStream on one machine with recorded data. Design: docs/adr/ADR-013.

## Run

```
# stop the normal stack (your data stays), and Ctrl+C `make api`
docker compose -f deploy/compose.yaml --profile pipeline down
(cd api && gradle bootJar)      # build the API
python3 loadtest/run.py quick   # about 10 minutes: does everything work here?
caffeinate -i python3 loadtest/run.py all    # about 75 minutes; leave the Mac alone, plugged in
```

Then `make up pipeline` brings the normal stack back. The tests use their own Docker project
(`skystream-load`) with empty volumes and remove it at the end. After an interrupted run:
`python3 loadtest/run.py clean`.

To include real browsers, run `make web` and keep http://localhost:5173 open during `freshness`: the page
sends its measured delays to the API. Do not use `quick` results anywhere: they are too short.

## What each test does

**freshness** replays recorded reports at 1x, 5x, 10x, 20x and 50x with fresh timestamps while 20 simulated
browsers watch the live map. For each speed: the delay from receiving a report to sending it (API) and to
its arrival (k6, and real browsers if any), how far each consumer group fell behind, how long it took to catch
up, and CPU and memory per container. "Keeps up" means caught up within 10 s of the end.

**cache** sends the same mix of requests (airport boards, flight tracks; popular ones more often) at a fixed
rate, once with the cache off and once with it on. Each run starts with an empty stack and gets the same data, so
only that switch differs.

**resilience** kills every service once with SIGKILL during a 10x replay. Then it reads everything that was
published to Kafka and works out which rows the database must have. Every position must be there once, and
every alert that an uninterrupted detector raises.

## Coordinated omission

A simple load tester sends a request, waits for the answer, then sends the next one. If the server stalls for
5 seconds, that tester records one slow request, although at 30 requests a second 150 users would have waited.
The worst moments are exactly the ones it does not measure. So k6 uses `constant-arrival-rate`: requests leave
on schedule, however slow the answers are. "Not sent in time" in the results counts requests k6 itself could
not send; it must be 0. The replay tool follows the same rule: every poll has a fixed due time, and the
results say if it was late.

## Reading the results

- Delays are percentiles from histograms: p95 = 800 ms means 95 of 100 reports took at most 800 ms.
- They start when SkyStream receives a report. The source is polled once a minute or slower, so the data itself
  can be older. Never call it "live to the second".
- The load generators share the machine with SkyStream, so a separate server would do a little better.
- A result is only worth quoting with its settings. Both are in the same file in `results/`.
