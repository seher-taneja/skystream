import type { Position } from "../live/types";

export const ROWS_PER_PAGE = 50;

export type Column = "flight" | "altitude" | "speed" | "climb" | "track" | "squawk" | "age";

export interface Sort {
  column: Column;
  descending: boolean;
}

function value(a: Position, column: Column): string | number | null {
  switch (column) {
    case "flight":
      return a.callsign ?? a.icao24.toUpperCase();
    case "altitude":
      return a.on_ground ? -10_000 : (a.alt_baro_ft ?? a.alt_geo_ft); // the ground is lowest
    case "speed":
      return a.gs_kt;
    case "climb":
      return a.vrate_fpm;
    case "track":
      return a.track_deg;
    case "squawk":
      return a.squawk;
    case "age":
      return -Date.parse(a.t_position);
  }
}

/** Unknown values are always last, whatever the direction. Equal ones keep a fixed order. */
export function sortAircraft(aircraft: readonly Position[], sort: Sort): Position[] {
  const direction = sort.descending ? -1 : 1;
  return [...aircraft].sort((a, b) => {
    const x = value(a, sort.column);
    const y = value(b, sort.column);
    if (x === null || y === null) {
      if (x !== y) return x === null ? 1 : -1;
    } else if (x !== y) {
      return (x < y ? -1 : 1) * direction;
    }
    return a.icao24 < b.icao24 ? -1 : 1;
  });
}

/** Matches the callsign, the aircraft address or the squawk code. */
export function searchAircraft(aircraft: readonly Position[], query: string): readonly Position[] {
  const wanted = query.replace(/\s+/g, "").toUpperCase();
  if (wanted === "") return aircraft;
  return aircraft.filter((a) =>
    [a.callsign, a.icao24.toUpperCase(), a.squawk].some((text) => text?.includes(wanted)),
  );
}

export function pageCount(rows: number): number {
  return Math.max(1, Math.ceil(rows / ROWS_PER_PAGE));
}
