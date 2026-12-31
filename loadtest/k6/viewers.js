// Simulated users, run by loadtest/run.py.
//
// readers  ask for the tracks of popular aircraft and the boards of popular airports, at a FIXED
//          number of requests a second ("constant-arrival-rate"). A tester that waits for each answer
//          before it asks again sends less exactly when the server is slow, and so never measures the
//          worst delays (coordinated omission). Here a slow answer does not delay the next request.
//          If k6 itself runs out of users it counts "dropped_iterations"; that must stay 0.
// watchers keep the live map open, as a browser does, and measure how old each report is when it
//          arrives. k6 runs on the same machine as the API, so both read the same clock.
import http from "k6/http";
import { check } from "k6";
import { Counter, Trend } from "k6/metrics";
import { WebSocket } from "k6/websockets";

const API = __ENV.API || "http://api:8080";
const SECONDS = Number(__ENV.SECONDS || 60);
const RATE = Number(__ENV.RATE || 0);
const WATCHERS = Number(__ENV.WATCHERS || 0);
const AIRCRAFT = (__ENV.AIRCRAFT || "").split(",").filter(Boolean);

const AIRPORTS = [
  "KDFW", "KATL", "KDEN", "KORD", "KLAX", "KJFK", "KLAS", "KMCO", "KMIA", "KCLT",
  "KSEA", "KPHX", "KSFO", "KEWR", "KIAH", "KBOS", "KAUS", "KSAT", "EGLL", "LFPG",
];
const VIEWS = [
  [-99.5, 29.5, -94.5, 34.5], // Texas, as the page opens
  [-99.5, 29.5, -94.5, 34.5],
  [-78, 37, -70, 43], // New York
  [-122, 32, -114, 38], // Los Angeles and Las Vegas
  [-4, 48, 5, 54], // London and Paris
];

const trackMs = new Trend("track_ms", true);
const boardMs = new Trend("board_ms", true);
const arrivalMs = new Trend("arrival_ms", true);
const reports = new Counter("reports_received");
const failed = new Counter("failed_requests");
const cut = new Counter("connections_cut");

const scenarios = {};
if (RATE > 0) {
  scenarios.readers = {
    executor: "constant-arrival-rate",
    rate: RATE,
    timeUnit: "1s",
    duration: `${SECONDS}s`,
    preAllocatedVUs: Math.max(20, RATE),
    maxVUs: Math.max(100, RATE * 10),
    exec: "reader",
  };
}
if (WATCHERS > 0) {
  scenarios.watchers = {
    executor: "per-vu-iterations",
    vus: WATCHERS,
    iterations: 1,
    maxDuration: `${SECONDS + 15}s`,
    exec: "watcher",
  };
}
export const options = {
  scenarios,
  summaryTrendStats: ["count", "min", "med", "p(95)", "p(99)", "max"],
};

/** The first items are chosen far more often than the last, as with real popularity. */
function popular(list) {
  return list[Math.floor(list.length * Math.random() ** 3)];
}

export function reader() {
  const board = AIRCRAFT.length === 0 || Math.random() < 0.4;
  const path = board
    ? `/api/v1/airports/${popular(AIRPORTS)}/board`
    : `/api/v1/aircraft/${popular(AIRCRAFT)}/track?minutes=30`;
  const response = http.get(API + path, { tags: { name: board ? "board" : "track" } });
  if (check(response, { "status 200": (r) => r.status === 200 })) {
    (board ? boardMs : trackMs).add(response.timings.duration);
  } else {
    failed.add(1);
  }
}

export function watcher() {
  const socket = new WebSocket(API.replace("http", "ws") + "/ws/live");
  let done = false;
  socket.onopen = () => {
    socket.send(JSON.stringify({ type: "viewport", bbox: VIEWS[__VU % VIEWS.length] }));
    setTimeout(() => {
      done = true;
      socket.close();
    }, SECONDS * 1000);
  };
  socket.onmessage = (event) => {
    const now = Date.now();
    const message = JSON.parse(event.data);
    if (message.type === "ping") {
      socket.send(JSON.stringify({ type: "pong", server_time: message.server_time }));
    } else if (message.type === "delta") {
      const old = message.filled || [];
      for (const aircraft of message.upserts) {
        if (old.includes(aircraft.icao24)) continue;
        arrivalMs.add(now - Date.parse(aircraft.t_received));
        reports.add(1);
      }
    }
  };
  socket.onclose = () => {
    if (!done) cut.add(1);
  };
}

export function handleSummary(data) {
  const values = (name) => (data.metrics[name] ? data.metrics[name].values : null);
  const count = (name) => (values(name) ? values(name).count : 0);
  return {
    stdout:
      "K6 " +
      JSON.stringify({
        track_ms: values("track_ms"),
        board_ms: values("board_ms"),
        arrival_ms: values("arrival_ms"),
        requests: count("http_reqs"),
        failed_requests: count("failed_requests"),
        dropped_iterations: count("dropped_iterations"),
        reports_received: count("reports_received"),
        connections_cut: count("connections_cut"),
      }) +
      "\n",
  };
}
