import { useCallback, useEffect, useState } from "react";
import { ServerClock } from "./live/clock";
import { LiveConnection } from "./live/connection";
import { LiveStore, throttle } from "./live/store";
import type { Alert, Box } from "./live/types";
import type { Target } from "./map/AircraftMap";
import { AircraftMap } from "./map/AircraftMap";
import { AircraftTable } from "./ui/AircraftTable";
import { AlertLog } from "./ui/AlertLog";
import { Announcer } from "./ui/Announcer";
import { useEvery, useReadable } from "./ui/hooks";
import { SelectedAircraft } from "./ui/SelectedAircraft";
import { StatusBar } from "./ui/StatusBar";

const TEXT_MS = 1_000; // status, alerts and the selected aircraft
const TABLE_MS = 2_000; // a table that changes faster cannot be read

function createLive() {
  const store = new LiveStore(new ServerClock());
  const scheme = location.protocol === "https:" ? "wss" : "ws";
  return {
    store,
    connection: new LiveConnection(store, `${scheme}://${location.host}/ws/live`),
    text: throttle(store, store.read, TEXT_MS),
    table: throttle(store, store.read, TABLE_MS),
  };
}

export function App() {
  const [{ store, connection, text, table }] = useState(createLive);
  const [selected, setSelected] = useState<string | null>(null);
  const [target, setTarget] = useState<Target | null>(null);
  const { zoomedIn } = useReadable(text);
  const serverNow = useEvery(
    1_000,
    useCallback(() => store.clock.serverNow(), [store]),
  );

  useEffect(() => {
    connection.start();
    return () => connection.stop();
  }, [connection]);

  const onView = useCallback((box: Box | null) => connection.look(box), [connection]);
  const showAlert = (alert: Alert) => {
    if (alert.lat === null || alert.lon === null) return;
    setSelected(alert.icao24);
    setTarget({ lat: alert.lat, lon: alert.lon });
  };

  return (
    <>
      <header>
        <h1>SkyStream</h1>
        <StatusBar live={text} serverNow={serverNow} />
      </header>
      <main>
        <div className="map-area">
          <AircraftMap
            store={store}
            selected={selected}
            target={target}
            zoomedIn={zoomedIn}
            onView={onView}
            onSelect={setSelected}
          />
          {selected !== null && (
            <SelectedAircraft
              live={text}
              icao24={selected}
              serverNow={serverNow}
              onClose={() => setSelected(null)}
            />
          )}
        </div>
        <AlertLog live={text} onShow={showAlert} />
        <AircraftTable live={table} serverNow={serverNow} selected={selected} onSelect={setSelected} />
      </main>
      <footer>
        <p>
          A learning project. Not for flight planning, operations or safety decisions: the data comes
          from volunteers and has gaps.
        </p>
        <p>
          Aircraft data from <a href="https://opensky-network.org">The OpenSky Network</a>. Map from{" "}
          <a href="https://openfreemap.org">OpenFreeMap</a>, ©{" "}
          <a href="https://www.openmaptiles.org">OpenMapTiles</a>, data ©{" "}
          <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>.
        </p>
      </footer>
      <Announcer store={store} />
    </>
  );
}
