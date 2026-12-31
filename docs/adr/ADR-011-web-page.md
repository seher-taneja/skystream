# ADR-011: front-end rendering, data store and accessible table

Status: proposed (Milestone 8 written; review it, then change to accepted)
Date: 2026-12-31

## Context

The page must move thousands of aircraft smoothly, and everything it shows must also work with a
keyboard and a screen reader (WCAG 2.1 AA). A map drawn on a canvas is invisible to a screen reader.

## Decision

**Map.** MapLibre draws all aircraft from one GeoJSON source with one symbol layer, on the graphics
card. The icon turns with the track and its colour shows selected, in alert, or old (no position for
3 minutes: longer than the 150 s between world snapshots, so normal gaps stay blue). The source is
replaced at most 4 times a second.

**Data outside React.** `LiveStore` holds aircraft and alerts. Components read it through
`useSyncExternalStore` and a `throttle` that delivers the first change at once and then the latest state
at most every 250 ms (map), 1 s (status, alerts) or 2 s (table). A message therefore never renders the
page by itself.

**Zoomed out too far.** The API answers views of at most 10 by 10 degrees. Beyond that the page hides the
aircraft and shows "Zoom in to see aircraft" with a button. Half a map of aircraft would mislead.

**Connection.** Retries after about 1, 2, 4 ... 30 s with a random part, so browsers do not all return
at once after a restart. 40 s without a message (the server pings every 15 s) counts as lost. After
connecting, the page loads the open alerts, so none that started meanwhile is missed.

**Table.** Real table elements, 50 rows per page, sort buttons in the headers, search. It lists the same
aircraft as the map. The focus stays on a row's button when the row moves.

**Announcements.** New alerts go to an assertive live region, once each. A polite region gives a summary
at most every 30 s. Alerts already open when the page loads are listed, not read out.

**Clock offset.** A computer's clock can be seconds wrong. offset = arrival - server_time - half the round
trip, taken from the ping with the shortest round trip of the last 8. Delays are measured on arrival of
the message; drawing can add up to 250 ms.

## When something is missing

- Map tiles unavailable: aircraft on a plain background, with a notice.
- No WebGL: a message instead of the map; table and alerts work for the home area.
- Old data although connected: the header says "Data delayed".

## Alternatives

See docs/design.md (Leaflet, deck.gl, Mapbox, a virtualized table). Asking the server for only the middle
10 degrees when zoomed out was rejected: the empty edges would look like empty sky.

## Tests

Vitest for the store, clock, retries, sorting and icons. Playwright in Chromium against the built page,
with the API played by the test (`web/e2e/fake-api.ts`): drawing, alerts, zoom, keyboard, reconnecting,
missing tiles, missing WebGL, and axe at 1280 and 375 px. Automated checks find only part of the problems:
VoiceOver must be tried by hand.
