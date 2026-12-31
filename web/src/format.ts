import type { Alert, AlertKind, Position } from "./live/types";

/** Older than this and an aircraft is greyed out. The whole world is polled every 150 s. */
export const OLD_AFTER_S = 180;

export const KIND_NAMES: Record<AlertKind, string> = {
  emergency_squawk: "Emergency code",
  rapid_descent: "Rapid descent",
  go_around: "Go-around",
  holding: "Holding",
};

const NUMBER = new Intl.NumberFormat("en-US");

export function name(a: { callsign: string | null; icao24: string }): string {
  return a.callsign ?? a.icao24.toUpperCase();
}

export function quantity(value: number | null): string {
  return value === null ? "–" : NUMBER.format(Math.round(value));
}

export function altitude(a: Position): string {
  return a.on_ground ? "Ground" : quantity(a.alt_baro_ft ?? a.alt_geo_ft);
}

export function ageSeconds(time: string, serverNow: number): number {
  return Math.max(0, Math.round((serverNow - Date.parse(time)) / 1000));
}

export function duration(seconds: number): string {
  return seconds < 90 ? `${seconds} s` : `${Math.round(seconds / 60)} min`;
}

export function clockTime(time: string): string {
  return `${new Date(time).toISOString().slice(11, 16)} UTC`;
}

/** What a screen reader says for a new alert. */
export function spokenAlert(alert: Alert): string {
  return `${KIND_NAMES[alert.kind]} alert: ${name(alert)}. ${alert.reason}`;
}

export function countOf(n: number, thing: string, plural = `${thing}s`): string {
  return `${NUMBER.format(n)} ${n === 1 ? thing : plural}`;
}
