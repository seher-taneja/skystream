import type { GeoJSONSource, StyleSpecification } from "maplibre-gl";
import { Map as MapLibre, NavigationControl, setWorkerUrl } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import { useEffect, useRef, useState } from "react";
import type { LiveStore } from "../live/store";
import { throttle } from "../live/store";
import type { Box } from "../live/types";
import { toFeatures } from "./features";
import { drawIcon, ICONS } from "./icons";
import { HOME, smallestZoom, toBox } from "./view";

setWorkerUrl(workerUrl);

const STYLE = "https://tiles.openfreemap.org/styles/positron";
/** Used when the map tiles cannot be loaded: the aircraft still show, on a plain background. */
const PLAIN: StyleSpecification = {
  version: 8,
  sources: {},
  layers: [{ id: "background", type: "background", paint: { "background-color": "#dfe7ec" } }],
};
const REDRAW_MS = 250; // at most 4 times a second
const AGE_CHECK_MS = 10_000;
const SOURCE = "aircraft";

/** Somewhere the page asks the map to go. A new object each time, so the same place works twice. */
export interface Target {
  lat: number;
  lon: number;
}

interface Props {
  store: LiveStore;
  selected: string | null;
  target: Target | null;
  zoomedIn: boolean;
  onView: (box: Box | null) => void;
  onSelect: (icao24: string | null) => void;
}

export function AircraftMap({ store, selected, target, zoomedIn, onView, onSelect }: Props) {
  const container = useRef<HTMLDivElement>(null);
  const mapRef = useRef<MapLibre | null>(null);
  const selectedRef = useRef(selected);
  const redrawRef = useRef<() => void>(() => {});
  const [failed, setFailed] = useState(false);
  const [plain, setPlain] = useState(false);

  // The map is created once and lives outside React; the handlers never change (see App).
  useEffect(() => {
    const element = container.current;
    if (!element) return;
    const [west, south, east, north] = HOME;
    const lowest = () => smallestZoom(element.clientWidth, element.clientHeight);
    let map: MapLibre;
    try {
      map = new MapLibre({
        container: element,
        style: STYLE,
        center: [(west + east) / 2, (south + north) / 2],
        zoom: Math.max(6.2, lowest() + 0.1),
        minZoom: 1.5,
        maxPitch: 0,
        dragRotate: false,
        renderWorldCopies: false,
        attributionControl: {
          customAttribution:
            '<a href="https://opensky-network.org" target="_blank" rel="noopener">Aircraft: The OpenSky Network</a>',
        },
        locale: {
          "Map.Title":
            "Map of aircraft. Move with the arrow keys, zoom with plus and minus. The table below lists the same aircraft.",
        },
      });
    } catch (error) {
      console.error("the map cannot be shown:", error); // usually no WebGL
      // eslint-disable-next-line react-hooks/set-state-in-effect -- known only after trying, once
      setFailed(true);
      onView(HOME); // the table and the alerts work without a map
      return;
    }
    mapRef.current = map;
    map.touchZoomRotate.disableRotation();
    map.keyboard.disableRotation();
    map.addControl(new NavigationControl({ showCompass: false }), "top-right");

    const view = throttle(store, store.read, REDRAW_MS);
    const redraw = () => {
      const { aircraft, alerts } = store.read();
      map
        .getSource<GeoJSONSource>(SOURCE)
        ?.setData(toFeatures(aircraft, alerts, selectedRef.current, store.clock.serverNow()));
    };
    redrawRef.current = redraw;

    map.on("style.load", () => {
      for (const icon of ICONS) {
        if (!map.hasImage(icon)) map.addImage(icon, drawIcon(icon), { pixelRatio: 2 });
      }
      map.addSource(SOURCE, { type: "geojson", data: { type: "FeatureCollection", features: [] } });
      map.addLayer({
        id: SOURCE,
        type: "symbol",
        source: SOURCE,
        layout: {
          "icon-image": ["get", "icon"],
          "icon-rotate": ["get", "track"],
          "icon-rotation-alignment": "map",
          "icon-allow-overlap": true,
          "icon-ignore-placement": true,
          "symbol-sort-key": ["get", "order"],
          "icon-size": ["interpolate", ["linear"], ["zoom"], 5, 0.65, 9, 1],
        },
      });
      redraw();
      element.dataset.ready = "true";
    });
    let triedPlain = false;
    map.on("error", (event) => {
      if (!triedPlain && !map.getSource(SOURCE)) {
        triedPlain = true;
        setPlain(true);
        map.setStyle(PLAIN);
      }
      console.warn("map:", event.error.message);
    });

    const look = () => onView(toBox(map.getBounds()));
    let moving: ReturnType<typeof setTimeout> | undefined;
    const lookSoon = () => {
      clearTimeout(moving);
      moving = setTimeout(look, 150); // one message per pan, not one per step
    };
    map.on("moveend", lookSoon);
    map.on("resize", lookSoon);
    look();

    map.on("click", (event) => {
      if (!map.getLayer(SOURCE)) return;
      const { x, y } = event.point;
      const near = map.queryRenderedFeatures([[x - 6, y - 6], [x + 6, y + 6]], { layers: [SOURCE] });
      onSelect((near[0]?.properties.icao24 as string | undefined) ?? null);
    });
    map.on("mouseenter", SOURCE, () => (map.getCanvas().style.cursor = "pointer"));
    map.on("mouseleave", SOURCE, () => (map.getCanvas().style.cursor = ""));

    const unsubscribe = view.subscribe(redraw);
    const ages = setInterval(redraw, AGE_CHECK_MS);
    return () => {
      unsubscribe();
      clearInterval(ages);
      clearTimeout(moving);
      map.remove();
      mapRef.current = null;
      redrawRef.current = () => {};
    };
  }, [store, onView, onSelect]);

  useEffect(() => {
    selectedRef.current = selected;
    redrawRef.current();
  }, [selected]);

  const zoomInTo = (at?: Target) => {
    const map = mapRef.current;
    const element = container.current;
    if (!map || !element) return;
    const lowest = smallestZoom(element.clientWidth, element.clientHeight) + 0.1;
    map.easeTo({
      center: at ? [at.lon, at.lat] : map.getCenter(),
      zoom: Math.max(map.getZoom(), at ? Math.max(lowest, 8) : lowest),
    });
  };
  const zoomRef = useRef(zoomInTo);
  useEffect(() => {
    zoomRef.current = zoomInTo;
  });
  useEffect(() => {
    if (target) zoomRef.current(target);
  }, [target]);

  return (
    <section className="map" aria-label="Map">
      <div ref={container} className="map-canvas" />
      {!zoomedIn && !failed && (
        <div className="map-notice">
          <p role="status">Zoom in to see aircraft</p>
          <button type="button" onClick={() => zoomInTo()}>
            Zoom in
          </button>
        </div>
      )}
      {failed && (
        <p className="map-notice">
          This browser cannot show the map. The table and the alerts below still work.
        </p>
      )}
      {plain && <p className="map-plain">Background map unavailable</p>}
    </section>
  );
}
