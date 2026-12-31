import type { Box } from "../live/types";

/** The server sends at most this many degrees at once (skystream.api.max-box-degrees). */
export const MAX_DEGREES = 10;

/** Dallas-Fort Worth, Houston, Austin and San Antonio: the collector polls this area most often. */
export const HOME: Box = [-99.5, 29.5, -94.5, 34.5];

export interface Edges {
  getWest(): number;
  getSouth(): number;
  getEast(): number;
  getNorth(): number;
}

/** The map's edges as a box for the server, or null when it shows too much. */
export function toBox(edges: Edges): Box | null {
  const round = (n: number, min: number, max: number) =>
    Math.min(max, Math.max(min, Math.round(n * 1e4) / 1e4));
  const box: Box = [
    round(edges.getWest(), -180, 180),
    round(edges.getSouth(), -90, 90),
    round(edges.getEast(), -180, 180),
    round(edges.getNorth(), -90, 90),
  ];
  const width = box[2] - box[0];
  const height = box[3] - box[1];
  const fits = width > 0 && height > 0 && width <= MAX_DEGREES && height <= MAX_DEGREES;
  return fits ? box : null;
}

/**
 * The smallest zoom at which a map of this size shows less than the limit. At zoom 0 the world is
 * 512 pixels wide, and each step doubles it.
 */
export function smallestZoom(widthPx: number, heightPx: number): number {
  const pixels = Math.max(widthPx, heightPx, 1);
  return Math.log2((360 * pixels) / (512 * MAX_DEGREES * 0.95));
}
