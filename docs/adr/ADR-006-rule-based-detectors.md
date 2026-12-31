# ADR-006: Rule-based detectors with per-aircraft state machines

Status: proposed (code and tests written; thresholds not yet tuned on recorded data)
Date: 2026-12-25

## Context

docs/design.md ("Decision: how the detectors work") fixes the shape: one state object per
aircraft, four rules, stable alert IDs, alerts that open, update and close. This ADR records how
that became code and the choices the design leaves open. Running the engine as a service (Kafka
in, alerts.v1 out, restart replay) is Prompt 5c and extends this ADR.

## Decision

- **One engine, one state object per aircraft** (`detectors.py`). `process(report)` returns the
  alerts opened, updated or closed by that report; `expire(now)` forgets aircraft not seen for
  6 minutes and closes their alerts. The engine keeps the design's deque of recent reports
  (at most 60, none older than 10 minutes before the newest) and exposes it through `history()`.
- **Event-time order.** A report whose `t_position` is not newer than the newest already
  processed for that aircraft (older, or a duplicate) is ignored by the rules.
- **Each rule is a small class with named states** and two methods, `step` and `close`
  (`rules.py`, `rapid_descent.py`). A rule keeps only the few numbers it needs, so it does not
  depend on how long the shared deque is. Holding is the exception that needs more than a few
  numbers: at 1 s spacing 60 reports cover only a minute, so it keeps its own track, thinned to
  one sample per 8 s and capped at 60 samples (480 s, the 8-minute window).
- **Stable alert IDs**: `kind.icao24.YYYYMMDDTHHMMSSZ` from the alert's start time. The shared
  `AlertSlot` class owns the lifecycle, so every rule opens once, updates on each report that
  continues the event, and closes once.
- **Thresholds** are the design's starting values (see the rule docstrings). Choices the design
  leaves open:
  - Emergency squawk: two reports in a row open, two normal codes in a row close; a report with no
    squawk is unknown and changes nothing. The alert starts at the first report with the code.
  - Rapid descent: vertical rate strictly below -5,000 ft/min and altitude strictly above 10,000 ft
    in every report of a run that lasts at least 30 s; a report missing either value ends an
    unconfirmed run; the alert closes at the first measured report that no longer qualifies.
  - Go-around: all of "within 10 nm, track within 20 degrees" are checked when the aircraft first
    gets below 1,000 ft above the airport; the alert starts at the lowest report, opens when it
    has climbed 500 ft, and closes on a report on the ground or 10 nm from the threshold. After
    any report on the ground the rule is idle for 5 minutes, so take-off climb-outs and
    touch-and-gos are not reported.
  - Holding: total turning in ONE direction (signed sum) of 360 degrees or more in the shortest
    stretch of at most 8 minutes, all positions within 10 nm of their average, above 3,000 ft. A
    weaving path never adds up. It closes after 4 minutes without the condition.
- **Airports** (`airports.py`): a dictionary from 1-degree cell to airports; `near()` checks the
  cell and its 8 neighbours (longitude wraps at the date line), then exact distances are
  computed on that short list. The loader keeps large, medium and small airports that have an
  elevation and at least one open paved runway end with a position and a heading: 9,178 airports
  and 22,592 runway ends from the 2026-12-24 OurAirports files, far more than the design's "about
  4,000" (which matches only medium and large airports).

## Alternatives

- A stream-processing framework (ADR-005): more machinery than four rules on one process need.
- Using only the shared deque in every rule: simpler, but a 60-report cap hides a hold or a go-around
  at 1 s spacing.
- Machine learning: no labelled alerts yet (see "When I would change it" in the design).

## Consequences

- At 60 s spacing a go-around's low point may fall between two reports, so the rule can miss
  it. The world snapshot (about 10 s apart over land, 60 s elsewhere) is good enough for most
  approaches near the focus area; recorded data will show how many are missed.
- A take-off whose first report is already airborne below 1,000 ft, aligned with the runway,
  looks like a go-around if it climbs 500 ft. Expect some false alarms; they are to be counted.
- Memory per aircraft is bounded: 60 reports, up to 60 hold samples, a handful of numbers per rule.

## Tuning after the first replay of a recorded day

I replayed one recorded day (803,777 reports, 34,750 aircraft) through the detectors. The first
version gave 2,313 alerts: 42 emergency squawk, 2 rapid descent, 2,101 go-around, 168 holding.
Reading the results showed three problems, fixed as refinements of the rules above (no change to
the design's thresholds):

- **Go-around:** about 70% of alerts were take-off climb-outs. A go-around now also requires a real
  approach: descending when it first gets below 1,000 ft above the airport, and at least 0.5 nm
  closer to the runway threshold while low. The alert closes 3 minutes after it opens. Negative
  heights above the airport (barometric altitude vs field elevation) are shown as 0 ft.
- **Rapid descent** (written by Claude, for Seher's review): both alerts had a bad vertical rate at a
  constant 39,000 ft. The altitude must now fall at least 1,000 ft over the run.
- **Holding:** the design says "focus area or receiver data only"; the first version ran worldwide.
  Now only reports inside the focus box, or with source "receiver", are judged.

After the changes the same day gives 370 alerts: 42 emergency squawk, 0 rapid descent,
288 go-around, 40 holding. Remaining known false alarms: general-aviation touch-and-goes.

Second pass: 59 go-around alerts "climbed" more than 5,000 ft, because one altitude reading jumped
(for example 1,250 ft to 33,500 ft in a minute). A climb faster than 8,000 ft/min from the low point
is now treated as a bad reading, and the quiet period after a report on the ground is 10 minutes.
Same day: 317 alerts (42 squawk, 235 go-around, 40 holding). Claude's pre-judging of the rows:
squawk 20 good / 22 unsure; go-around 46 good / 11 false / 178 unsure; holding 5 good / 5 false /
30 unsure. These are heuristic judgements, not ground truth.

## Go-arounds: airline flights only (2026-12-31, decided by Seher)

On the live page 22 of 24 open alerts were go-arounds, nearly all small aircraft practising
touch-and-goes. With about a minute between positions, the moment on the ground is never seen, so they
cannot be told apart from go-arounds. False alarms on that scale bury the real alerts.

The rule now also needs an airline-style callsign (three letters, then a digit: `SWA123`) and a ground
speed of at least 110 kt in every report while low. Measured on five recorded hours (2026-12-30, 19 to 24
UTC, 1,331,033 reports, 32,894 aircraft):

| Rule | Go-around alerts |
|---|---|
| before | 1,293 |
| airline-style callsign | 280, mostly flight schools (CXK, LFA, NDU) and the Civil Air Patrol |
| callsign and at least 110 kt | 8, all airliners at large airports |

Among those 280, the airliners whose track looks like a real go-around never flew below 119 kt; no
flight-school aircraft stayed above 106 kt. The speed also removes airliners that had landed without
reporting it (some showed 12 kt).

Rejected: only airports with scheduled service (71 alerts, still mostly schools, and it drops cargo
airports); ignoring anything that got within 50 ft of the runway (the low point often falls between two
reports).

Cost: go-arounds of private, military and slow regional aircraft are missed, and an airliner in a strong
headwind can be (SWA8502, 107 kt). The threshold was chosen on the same five hours it is measured on,
so check it on other days. The 8 alerts have not been confirmed by hand.
