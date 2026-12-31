import { ageSeconds, altitude, duration, name, quantity } from "../format";
import type { LiveState, Readable } from "../live/store";
import { useReadable } from "./hooks";

interface Props {
  live: Readable<LiveState>;
  icao24: string;
  serverNow: number;
  onClose: () => void;
}

export function SelectedAircraft({ live, icao24, serverNow, onClose }: Props) {
  const aircraft = useReadable(live).aircraft.find((a) => a.icao24 === icao24);
  return (
    <section className="selected-card" aria-label="Selected aircraft">
      <div className="section-head">
        <h2>{aircraft ? name(aircraft) : icao24.toUpperCase()}</h2>
        <button type="button" onClick={onClose}>
          Close
        </button>
      </div>
      {aircraft ? (
        <dl>
          <dt>Altitude</dt>
          <dd>{altitude(aircraft)}{aircraft.on_ground ? "" : " ft"}</dd>
          <dt>Speed</dt>
          <dd>{quantity(aircraft.gs_kt)} kt</dd>
          <dt>Climb</dt>
          <dd>{quantity(aircraft.vrate_fpm)} ft/min</dd>
          <dt>Squawk</dt>
          <dd>{aircraft.squawk ?? "–"}</dd>
          <dt>Address</dt>
          <dd>{aircraft.icao24.toUpperCase()}</dd>
          <dt>Last position</dt>
          <dd>{duration(ageSeconds(aircraft.t_position, serverNow))} ago</dd>
        </dl>
      ) : (
        <p>Not in view any more.</p>
      )}
    </section>
  );
}
