import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { aircraft, alert } from "../../e2e/fake-api";
import { ServerClock } from "./clock";
import { retryDelay } from "./connection";
import { LiveStore, throttle } from "./store";
import type { Alert } from "./types";
import { parseMessage } from "./types";

const T0 = Date.parse("2026-12-31T12:00:00Z");
const iso = (ms: number) => new Date(T0 + ms).toISOString();

beforeEach(() => void vi.useFakeTimers({ now: T0 }));
afterEach(() => void vi.useRealTimers());

function store() {
  const s = new LiveStore(new ServerClock());
  s.apply({ type: "snapshot", aircraft: [aircraft("a00001", 32, -97)], server_time: iso(0) });
  return s;
}
const ids = (s: LiveStore) => s.read().aircraft.map((a) => a.icao24);

// ---- store --------------------------------------------------------------------------------

test("a delta adds, replaces and removes", () => {
  const s = store();
  s.apply({
    type: "delta",
    upserts: [aircraft("a00001", 33, -97), aircraft("a00002", 32, -97)],
    removes: [],
    server_time: iso(0),
  });
  expect(ids(s)).toEqual(["a00001", "a00002"]);
  expect(s.read().aircraft[0]?.lat).toBe(33);
  s.apply({ type: "delta", upserts: [], removes: ["a00001"], server_time: iso(0) });
  expect(ids(s)).toEqual(["a00002"]);
});

test("after the map moved, deltas of the old view are ignored until the new snapshot", () => {
  const s = store();
  s.setView(true);
  s.apply({ type: "delta", upserts: [aircraft("a00002", 32, -97)], removes: [], server_time: iso(0) });
  expect(ids(s)).toEqual(["a00001"]);
  s.apply({ type: "snapshot", aircraft: [aircraft("b00001", 40, -80)], server_time: iso(0) });
  expect(ids(s)).toEqual(["b00001"]);
});

test("zoomed out too far there are no aircraft, even if a late snapshot arrives", () => {
  const s = store();
  s.setView(false);
  s.apply({ type: "snapshot", aircraft: [aircraft("a00001", 32, -97)], server_time: iso(0) });
  expect(s.read()).toMatchObject({ zoomedIn: false, aircraft: [] });
});

test("an alert is announced once; older news about it is ignored", () => {
  const s = store();
  const heard: Alert[][] = [];
  s.onNewAlerts((a) => heard.push(a));
  const at = (t: number, status: Alert["status"]) =>
    alert("a00001", { t_start: iso(0), t_updated: iso(t), status });
  s.apply({ type: "alert", alert: at(0, "open") });
  s.apply({ type: "alert", alert: at(60, "closed") });
  s.apply({ type: "alert", alert: at(30, "updated") }); // late
  s.apply({ type: "alert", alert: at(60, "updated") }); // same time, but closed is final
  expect(heard).toHaveLength(1);
  expect(s.read().alerts.map((a) => a.status)).toEqual(["closed"]);
});

test("the alert log keeps 100 and forgets closed alerts first", () => {
  const s = store();
  s.addAlerts([alert("f00000", { status: "closed", t_updated: iso(9e6) })], false);
  s.addAlerts(
    Array.from({ length: 100 }, (_, i) => alert(`e${i}`, { alert_id: `x.${i}`, t_updated: iso(i) })),
    false,
  );
  expect(s.read().alerts).toHaveLength(100);
  expect(s.read().alerts.some((a) => a.status === "closed")).toBe(false);
});

test("throttle passes the first change at once and the last one at the end", () => {
  const s = store();
  const view = throttle(s, s.read, 1000);
  const seen: number[] = [];
  const stop = view.subscribe(() => seen.push(view.getSnapshot().aircraft.length));
  vi.advanceTimersByTime(5000);
  for (let i = 2; i <= 6; i++) {
    s.apply({ type: "delta", upserts: [aircraft(`a0000${i}`, 32, -97)], removes: [], server_time: iso(0) });
    vi.advanceTimersByTime(100);
  }
  expect(seen).toEqual([2]);
  expect(view.getSnapshot()).toBe(view.getSnapshot()); // the same object, or React would loop
  vi.advanceTimersByTime(1000);
  expect(seen).toEqual([2, 6]);
  stop();
  s.setView(true);
  vi.advanceTimersByTime(5000);
  expect(seen).toHaveLength(2);
});

// ---- clock, retries, messages ---------------------------------------------------------------

test("the clock offset is found from pings, using the shortest round trip", () => {
  const clock = new ServerClock();
  const AHEAD = 2000; // this computer is 2 s ahead of the server
  clock.onPing(iso(0), undefined, T0 + AHEAD + 20); // 20 ms on the way
  expect(clock.preciseOffset()).toBeNull();
  clock.onPing(iso(15_000), 40, T0 + 15_000 + AHEAD + 300); // a slow, one-sided trip
  expect(clock.preciseOffset()).toBe(AHEAD);
  clock.onPing(iso(30_000), 350, T0 + 30_000 + AHEAD + 20);
  expect(clock.preciseOffset()).toBe(AHEAD); // the slow sample does not win
  expect(clock.serverNow(T0 + AHEAD)).toBe(T0);
});

test("a round trip is never paired with a ping of the previous connection", () => {
  const clock = new ServerClock();
  clock.onPing(iso(0), undefined, T0);
  clock.onDisconnect();
  clock.onPing(iso(1000), 40, T0 + 1000);
  expect(clock.preciseOffset()).toBeNull();
});

test("retries wait longer each time, up to 30 s, with a random part", () => {
  expect([0, 1, 2, 10].map((n) => retryDelay(n, () => 1))).toEqual([1000, 2000, 4000, 30_000]);
  expect([0, 1, 2, 10].map((n) => retryDelay(n, () => 0))).toEqual([500, 1000, 2000, 15_000]);
});

test("unknown or broken messages are ignored", () => {
  for (const text of ["", "null", "[]", "{}", '{"type":"other"}']) expect(parseMessage(text)).toBeNull();
  expect(parseMessage('{"type":"error","message":"x"}')).toEqual({ type: "error", message: "x" });
});
