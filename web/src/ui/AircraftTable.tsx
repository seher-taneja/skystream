import { useState } from "react";
import { ageSeconds, altitude, countOf, duration, name, OLD_AFTER_S, quantity } from "../format";
import type { LiveState, Readable } from "../live/store";
import { useReadable } from "./hooks";
import type { Column, Sort } from "./table";
import { pageCount, ROWS_PER_PAGE, searchAircraft, sortAircraft } from "./table";

const COLUMNS: { id: Column; label: string; unit?: string; text?: boolean }[] = [
  { id: "flight", label: "Flight", text: true },
  { id: "altitude", label: "Altitude", unit: "ft" },
  { id: "speed", label: "Speed", unit: "kt" },
  { id: "climb", label: "Climb", unit: "ft/min" },
  { id: "track", label: "Track", unit: "°" },
  { id: "squawk", label: "Squawk" },
  { id: "age", label: "Last position" },
];

interface Props {
  live: Readable<LiveState>;
  serverNow: number;
  selected: string | null;
  onSelect: (icao24: string) => void;
}

export function AircraftTable({ live, serverNow, selected, onSelect }: Props) {
  const { aircraft, zoomedIn } = useReadable(live);
  const [query, setQuery] = useState("");
  const [sort, setSort] = useState<Sort>({ column: "flight", descending: false });
  const [wantedPage, setPage] = useState(1);

  const found = sortAircraft(searchAircraft(aircraft, query), sort);
  const pages = pageCount(found.length);
  const page = Math.min(wantedPage, pages); // aircraft may leave while the last page is open
  const first = (page - 1) * ROWS_PER_PAGE;
  const rows = found.slice(first, first + ROWS_PER_PAGE);

  const sortBy = (column: Column) => {
    setSort((s) => ({ column, descending: s.column === column && !s.descending }));
    setPage(1);
  };

  let empty = "No aircraft in this part of the map right now.";
  if (!zoomedIn) empty = "Zoom in on the map to list aircraft.";
  else if (query.trim() !== "") empty = `No aircraft in view match “${query.trim()}”.`;

  return (
    <section className="aircraft" aria-labelledby="aircraft-title">
      <div className="section-head">
        <h2 id="aircraft-title">Aircraft in view</h2>
        <label className="search">
          Search
          <input
            type="search"
            value={query}
            placeholder="Flight, address or squawk"
            onChange={(e) => {
              setQuery(e.target.value);
              setPage(1);
            }}
          />
        </label>
      </div>
      <div className="table-scroll" role="region" aria-label="Aircraft table" tabIndex={0}>
        <table>
          <caption className="visually-hidden">
            Aircraft in the current map view. The column headers are buttons that sort.
          </caption>
          <thead>
            <tr>
              {COLUMNS.map((c) => {
                const active = sort.column === c.id;
                return (
                  <th
                    key={c.id}
                    scope="col"
                    className={c.text ? undefined : "number"}
                    aria-sort={active ? (sort.descending ? "descending" : "ascending") : undefined}
                  >
                    <button type="button" onClick={() => sortBy(c.id)}>
                      {c.label}
                      {c.unit && <span className="unit"> ({c.unit})</span>}
                      <span aria-hidden="true" className="arrow">
                        {active ? (sort.descending ? "▼" : "▲") : ""}
                      </span>
                    </button>
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody>
            {rows.map((a) => {
              const age = ageSeconds(a.t_position, serverNow);
              return (
                <tr
                  key={a.icao24}
                  className={[a.icao24 === selected && "selected", age > OLD_AFTER_S && "old"]
                    .filter(Boolean)
                    .join(" ")}
                >
                  <th scope="row">
                    <button
                      type="button"
                      aria-pressed={a.icao24 === selected}
                      onClick={() => onSelect(a.icao24)}
                    >
                      {name(a)}
                    </button>
                  </th>
                  <td>{altitude(a)}</td>
                  <td>{quantity(a.gs_kt)}</td>
                  <td>{quantity(a.vrate_fpm)}</td>
                  <td>{quantity(a.track_deg)}</td>
                  <td>{a.squawk ?? "–"}</td>
                  <td>{duration(age)} ago</td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {rows.length === 0 && <p className="empty">{empty}</p>}
      </div>
      <nav className="pages" aria-label="Table pages">
        <button type="button" disabled={page === 1} onClick={() => setPage(page - 1)}>
          Previous
        </button>
        <span>
          Page {page} of {pages} ({countOf(found.length, "aircraft", "aircraft")})
        </span>
        <button type="button" disabled={page === pages} onClick={() => setPage(page + 1)}>
          Next
        </button>
      </nav>
    </section>
  );
}
