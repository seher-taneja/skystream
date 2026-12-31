import { clockTime, KIND_NAMES, name } from "../format";
import type { LiveState, Readable } from "../live/store";
import type { Alert } from "../live/types";
import { useReadable } from "./hooks";

interface Props {
  live: Readable<LiveState>;
  onShow: (alert: Alert) => void;
}

export function AlertLog({ live, onShow }: Props) {
  const { alerts } = useReadable(live);
  const open = alerts.filter((a) => a.status !== "closed").length;
  return (
    <section className="alerts" aria-labelledby="alerts-title">
      <div className="section-head">
        <h2 id="alerts-title">Alerts</h2>
        <span>{open} open</span>
      </div>
      {alerts.length === 0 ? (
        <p className="empty">
          No alerts yet. Emergency codes, rapid descents, go-arounds and holding appear here.
        </p>
      ) : (
        <ol>
          {alerts.map((a) => (
            <li key={a.alert_id} className={`alert ${a.severity} ${a.status}`}>
              <div className="alert-head">
                <strong>{KIND_NAMES[a.kind]}</strong>
                <span>
                  {a.severity} severity, {a.status === "closed" ? "closed" : "open"}
                </span>
              </div>
              <p>
                {name(a)}: {a.reason}
              </p>
              <div className="alert-foot">
                <time dateTime={a.t_start}>{clockTime(a.t_start)}</time>
                {a.lat !== null && a.lon !== null && (
                  <button
                    type="button"
                    aria-label={`Show on map: ${name(a)}`}
                    onClick={() => onShow(a)}
                  >
                    Show on map
                  </button>
                )}
              </div>
            </li>
          ))}
        </ol>
      )}
    </section>
  );
}
