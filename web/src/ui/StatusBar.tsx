import { ageSeconds, countOf, duration } from "../format";
import type { Connection, LiveState, Readable } from "../live/store";
import { useReadable } from "./hooks";

/** The world is polled every 150 s; well after that something upstream has stopped. */
const DELAYED_AFTER_S = 240;

const CONNECTION: Record<Connection, string> = {
  connecting: "Connecting",
  live: "Live",
  reconnecting: "Connection lost, trying again",
};

export function StatusBar({ live, serverNow }: { live: Readable<LiveState>; serverNow: number }) {
  const { connection, aircraft, zoomedIn } = useReadable(live);
  const newest = aircraft.reduce((max, a) => (a.t_received > max ? a.t_received : max), "");
  const age = newest === "" ? null : ageSeconds(newest, serverNow);
  const delayed = connection === "live" && age !== null && age > DELAYED_AFTER_S;
  return (
    <p className={`status ${delayed ? "delayed" : connection}`}>
      <span className="dot" aria-hidden="true" />
      <strong>{delayed ? "Data delayed" : CONNECTION[connection]}</strong>
      {zoomedIn && <span>{countOf(aircraft.length, "aircraft", "aircraft")} in view</span>}
      {age !== null && <span>newest report {duration(age)} ago</span>}
    </p>
  );
}
