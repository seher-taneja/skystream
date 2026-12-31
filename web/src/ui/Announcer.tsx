import { useEffect, useState } from "react";
import { countOf, spokenAlert } from "../format";
import type { LiveStore } from "../live/store";
import type { Alert } from "../live/types";

const SUMMARY_MS = 30_000;
const CLEAR_MS = 15_000;
const URGENCY = ["high", "medium", "low"];

/**
 * What a screen reader hears. New alerts interrupt (assertive). A summary of the traffic waits for
 * a pause (polite) and comes at most every 30 seconds, because the numbers never stop changing.
 */
export function Announcer({ store }: { store: LiveStore }) {
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [summary, setSummary] = useState("");

  useEffect(() => {
    let clear: ReturnType<typeof setTimeout> | undefined;
    const stop = store.onNewAlerts((fresh) => {
      // Added to what is there: replacing it could cut off an alert before it is read out.
      setAlerts((shown) => [
        ...shown,
        ...[...fresh].sort((a, b) => URGENCY.indexOf(a.severity) - URGENCY.indexOf(b.severity)),
      ]);
      clearTimeout(clear);
      clear = setTimeout(() => setAlerts([]), CLEAR_MS);
    });
    return () => {
      stop();
      clearTimeout(clear);
    };
  }, [store]);

  useEffect(() => {
    const timer = setInterval(() => {
      const { aircraft, alerts: all, zoomedIn, connection } = store.read();
      const open = all.filter((a) => a.status !== "closed").length;
      setSummary(
        connection !== "live"
          ? "Connection lost. Trying again."
          : zoomedIn
            ? `${countOf(aircraft.length, "aircraft", "aircraft")} in view, ${countOf(open, "open alert")}.`
            : "Zoom in on the map to see aircraft.",
      );
    }, SUMMARY_MS);
    return () => clearInterval(timer);
  }, [store]);

  return (
    <div className="visually-hidden">
      <div aria-live="assertive" data-testid="new-alerts">
        {alerts.map((a) => (
          <p key={a.alert_id}>{spokenAlert(a)}</p>
        ))}
      </div>
      <div aria-live="polite" data-testid="summary">
        {summary}
      </div>
    </div>
  );
}
