import type { FeatureCollection, Point } from "geojson";
import { ageSeconds, OLD_AFTER_S } from "../format";
import type { Alert, Position } from "../live/types";

export type Icon = "plane" | "plane-old" | "plane-alert" | "plane-selected";

export interface AircraftProperties {
  icao24: string;
  icon: Icon;
  track: number;
  /** Drawn later, so on top. */
  order: number;
}

/** All aircraft as one GeoJSON source, which MapLibre draws on the graphics card in one go. */
export function toFeatures(
  aircraft: readonly Position[],
  alerts: readonly Alert[],
  selected: string | null,
  serverNow: number,
): FeatureCollection<Point, AircraftProperties> {
  const inAlert = new Set(alerts.filter((a) => a.status !== "closed").map((a) => a.icao24));
  return {
    type: "FeatureCollection",
    features: aircraft.map((a) => {
      const icon: Icon =
        a.icao24 === selected
          ? "plane-selected"
          : inAlert.has(a.icao24)
            ? "plane-alert"
            : ageSeconds(a.t_position, serverNow) > OLD_AFTER_S
              ? "plane-old"
              : "plane";
      return {
        type: "Feature",
        geometry: { type: "Point", coordinates: [a.lon, a.lat] },
        properties: {
          icao24: a.icao24,
          icon,
          track: a.track_deg ?? 0,
          order: ["plane-old", "plane", "plane-alert", "plane-selected"].indexOf(icon),
        },
      };
    }),
  };
}
