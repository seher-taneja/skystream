import { expect, test } from "vitest";
import { aircraft, alert } from "../../e2e/fake-api";
import { altitude, duration, spokenAlert } from "../format";
import { toFeatures } from "../map/features";
import { smallestZoom, toBox } from "../map/view";
import { pageCount, searchAircraft, sortAircraft } from "./table";

const edges = (w: number, s: number, e: number, n: number) => ({
  getWest: () => w,
  getSouth: () => s,
  getEast: () => e,
  getNorth: () => n,
});

test("a view of up to 10 by 10 degrees becomes a box, a larger one does not", () => {
  expect(toBox(edges(-99.500001, 29.5, -94.5, 34.5))).toEqual([-99.5, 29.5, -94.5, 34.5]);
  expect(toBox(edges(-100, 30, -90, 40))).toEqual([-100, 30, -90, 40]);
  expect(toBox(edges(-100, 30, -89.9, 40))).toBeNull();
  expect(toBox(edges(-100, 30, -95, 40.1))).toBeNull();
});

test("the edge of the world is cut off", () => {
  expect(toBox(edges(175, 60, 183, 66))).toEqual([175, 60, 180, 66]);
  expect(toBox(edges(181, 60, 185, 66))).toBeNull();
});

test("at the smallest zoom a wide map shows just under 10 degrees", () => {
  const degrees = (1400 * 360) / (512 * 2 ** smallestZoom(1400, 600));
  expect(degrees).toBeCloseTo(9.5);
});

const planes = [
  aircraft("a1", 1, 1, { callsign: "SWA1", alt_baro_ft: 5000 }),
  aircraft("a2", 1, 1, { callsign: null, alt_baro_ft: null }),
  aircraft("a3", 1, 1, { callsign: "AAL2", on_ground: true, squawk: "7700" }),
];
const order = (column: "altitude" | "flight", descending: boolean) =>
  sortAircraft(planes, { column, descending }).map((a) => a.icao24);

test("sorting puts the ground lowest and unknown values last both ways", () => {
  expect(order("altitude", false)).toEqual(["a3", "a1", "a2"]);
  expect(order("altitude", true)).toEqual(["a1", "a3", "a2"]);
  expect(order("flight", false)).toEqual(["a2", "a3", "a1"]); // A2, AAL2, SWA1
});

test("search finds callsign, address and squawk", () => {
  const find = (q: string) => searchAircraft(planes, q).map((a) => a.icao24);
  expect(find("swa 1")).toEqual(["a1"]);
  expect(find("a2")).toEqual(["a2"]);
  expect(find("7700")).toEqual(["a3"]);
  expect(find(" ")).toHaveLength(3);
});

test("there is always at least one page", () => {
  expect([0, 50, 51].map(pageCount)).toEqual([1, 1, 2]);
});

test("the icon shows selected, alert, old and normal, in that order of importance", () => {
  const now = Date.now();
  const old = { t_position: new Date(now - 181_000).toISOString() };
  const four = ["a1", "a2", "a3", "a4"].map((id) => aircraft(id, 1, 2, old));
  four[3] = aircraft("a4", 1, 2);
  const alerts = [alert("a1"), alert("a2"), alert("a3", { alert_id: "c", status: "closed" })];
  const features = toFeatures(four, alerts, "a1", now).features;
  expect(features.map((f) => f.properties.icon)).toEqual([
    "plane-selected",
    "plane-alert",
    "plane-old",
    "plane",
  ]);
  expect(features[0]?.geometry.coordinates).toEqual([2, 1]); // longitude first
});

test("words for people", () => {
  expect(altitude(aircraft("a1", 1, 1, { on_ground: true }))).toBe("Ground");
  expect(altitude(aircraft("a1", 1, 1, { alt_baro_ft: null, alt_geo_ft: 1234.4 }))).toBe("1,234");
  expect([duration(89), duration(90)]).toEqual(["89 s", "2 min"]);
  expect(spokenAlert(alert("a1", { callsign: null, reason: "Why." }))).toBe("Emergency code alert: A1. Why.");
});
