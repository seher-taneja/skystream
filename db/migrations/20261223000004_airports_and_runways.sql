-- migrate:up
-- Reference data loaded from the free OurAirports dataset (airports.csv and runways.csv).
-- Only what the detectors and the airport board need is kept.
CREATE TABLE airports (
  ident           text             PRIMARY KEY,   -- OurAirports ident, e.g. KAUS
  iata_code       text,
  name            text             NOT NULL,
  type            text             NOT NULL,      -- e.g. large_airport, medium_airport
  lat             double precision NOT NULL,
  lon             double precision NOT NULL,
  elevation_ft    integer,
  iso_country     text,
  municipality    text
);

-- One row per runway, with both ends as in runways.csv (le = low-numbered end, he = high end).
-- Headings are true degrees, as published by OurAirports.
CREATE TABLE runways (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  airport_ident   text             NOT NULL REFERENCES airports (ident) ON DELETE CASCADE,
  length_ft       integer,
  width_ft        integer,
  surface         text,
  closed          boolean          NOT NULL DEFAULT false,
  le_ident        text,
  le_lat          double precision,
  le_lon          double precision,
  le_elevation_ft integer,
  le_heading_deg  real,
  he_ident        text,
  he_lat          double precision,
  he_lon          double precision,
  he_elevation_ft integer,
  he_heading_deg  real,
  -- Loading the same file twice must not duplicate runways.
  CONSTRAINT runways_airport_ends_key UNIQUE (airport_ident, le_ident, he_ident)
);

CREATE INDEX runways_airport_idx ON runways (airport_ident);
CREATE INDEX airports_location_idx ON airports (lat, lon);

-- migrate:down
DROP TABLE runways;
DROP TABLE airports;
