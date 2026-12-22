# ADR-002: JSON event contract with units in field names and two timestamps

Status: accepted
Date: 2026-12-22

## Context

Several services (a Python collector and consumers, a Java API, a browser) exchange aircraft
positions and alerts through Kafka. OpenSky sends metres and metres per second, but every
threshold and display in aviation uses feet, knots and feet per minute. Reports arrive late
and out of order, and SkyStream must measure its own delay. Expected volume is a few thousand
events a second at most, about 300 bytes each.

## Decision

- JSON events with `schema_version` 1. The JSON Schema files `schemas/position.v1.json` and
  `schemas/alert.v1.json` are the contract. Python validates against them, and Java will
  validate the same sample files in `schemas/samples/`.
- Units are in the field names (`alt_baro_ft`, `gs_kt`, `vrate_fpm`, `track_deg`). Conversion
  from OpenSky's units happens once, in the collector (`skystream_ingest.units`), using exact
  factors (1 ft = 0.3048 m, 1 kt = 1852/3600 m/s). Rounding happens once, when the event is
  built: whole feet, whole feet per minute, knots to one decimal.
- Two timestamps, both RFC 3339 UTC strings ending in `Z`: `t_position` (event time, drives
  all logic) and `t_received` (arrival at SkyStream, measures our own delay).
- Strict schema: unknown fields are rejected (`additionalProperties: false`), identifiers and
  codes have patterns (`icao24` six lowercase hex characters, `squawk` four octal digits,
  callsign upper-case up to 8 characters), and values have the bounds the collector's cleaning
  rules use (latitude +-90, altitude -1,500 to 60,000 ft). Required: `schema_version`,
  `icao24`, `source`, `lat`, `lon`, `on_ground`, `t_position`, `t_received`; everything else
  may be null or absent.
- `source` is `opensky`, `receiver` or `replay`; `position_source` is `adsb`, `asterix`,
  `mlat` or `flarm` (OpenSky's categories). These value sets are proposals made when writing
  the contract; the design does not list them.
- Alerts (`alert.v1.json`) carry a stable `alert_id`, `kind`, `severity`, a `status` of
  `open`, `updated` or `closed`, start, update and optional close times, an optional
  position and a one-sentence `reason`. The field list was proposed when writing the contract;
  the design only gives the lifecycle and the stable id.

## Alternatives

- Keep SI units in events and convert when displaying: every rule would have to remember the
  unit, which is the classic unit bug.
- Avro or Protobuf with a schema registry: smaller and enforced across languages, but extra
  infrastructure that is not worth it for one team and this volume.
- Pydantic models as the contract: a second definition of the schema in Python that could
  drift from the file Java uses. The Python model is a plain frozen dataclass that validates
  through the schema file.
- A single timestamp: cannot tell source lateness from SkyStream's own delay.

## Consequences

- One place defines the contract, and both languages test against the same samples.
- Adding a field is a new schema version, because unknown fields are rejected.
- The pattern cannot reject dates that do not exist (30 February); `skystream_ingest.schema`
  parses timestamps as a second check, and the Java side must do the same.
- Schema files are read from the repository root for now. Packaging them into the server
  image is a task for the deployment milestone.
- Revisit (Protobuf or Avro with a registry and compatibility checks in CI) when other teams
  consume the topics or volume grows a hundredfold.
