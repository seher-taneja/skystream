/** The messages of WS /ws/live. Field names, with their units, come from schemas/*.json. */

export interface Position {
  icao24: string;
  callsign: string | null;
  lat: number;
  lon: number;
  alt_baro_ft: number | null;
  alt_geo_ft: number | null;
  gs_kt: number | null;
  track_deg: number | null;
  vrate_fpm: number | null;
  on_ground: boolean;
  squawk: string | null;
  t_position: string;
  t_received: string;
}

export type AlertKind = "emergency_squawk" | "rapid_descent" | "go_around" | "holding";

export interface Alert {
  alert_id: string;
  kind: AlertKind;
  severity: "high" | "medium" | "low";
  status: "open" | "updated" | "closed";
  icao24: string;
  callsign: string | null;
  t_start: string;
  t_updated: string;
  lat: number | null;
  lon: number | null;
  reason: string;
}

/** West, south, east, north, in degrees. */
export type Box = [minLon: number, minLat: number, maxLon: number, maxLat: number];

export type ServerMessage =
  | { type: "snapshot"; aircraft: Position[]; server_time: string }
  | {
      type: "delta";
      upserts: Position[];
      removes: string[];
      /** Upserts that are old states from Redis, not fresh reports. */
      filled?: string[];
      server_time: string;
    }
  | { type: "alert"; alert: Alert }
  | { type: "ping"; server_time: string; round_trip_ms?: number }
  | { type: "error"; message: string };

const TYPES = ["snapshot", "delta", "alert", "ping", "error"];

/** Null for anything that is not one of our messages. The contents are trusted: it is our server. */
export function parseMessage(text: string): ServerMessage | null {
  try {
    const value: unknown = JSON.parse(text);
    if (typeof value === "object" && value !== null && "type" in value) {
      return TYPES.includes(String(value.type)) ? (value as ServerMessage) : null;
    }
  } catch {
    // not JSON
  }
  return null;
}
