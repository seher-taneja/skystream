import type { ServerClock } from "./clock";
import type { Alert, Position, ServerMessage } from "./types";

export type Connection = "connecting" | "live" | "reconnecting";

/** What components read. A new object after every change, never modified. */
export interface LiveState {
  connection: Connection;
  /** False while the map shows more than the server sends at once. */
  zoomedIn: boolean;
  aircraft: readonly Position[];
  alerts: readonly Alert[]; // newest start first
}

const MAX_ALERTS = 100;
const STATUS_ORDER = ["open", "updated", "closed"];

/** True when `a` says something later than `b` about the same alert. */
function isNewer(a: Alert, b: Alert): boolean {
  const byTime = Date.parse(a.t_updated) - Date.parse(b.t_updated);
  return byTime > 0 || (byTime === 0 && STATUS_ORDER.indexOf(a.status) > STATUS_ORDER.indexOf(b.status));
}

/**
 * All live data, outside React. Messages arrive several times a second; if each one set React
 * state, the whole page would render each time. Components subscribe through `throttle` below and
 * render only as often as they need.
 */
export class LiveStore {
  private aircraft = new Map<string, Position>();
  private alerts = new Map<string, Alert>();
  private connection: Connection = "connecting";
  private zoomedIn = true;
  private waitingForSnapshot = true;
  private listeners = new Set<() => void>();
  private newAlertListeners = new Set<(alerts: Alert[]) => void>();
  private cached: LiveState | null = null;

  constructor(readonly clock: ServerClock) {}

  // ---- reading ----------------------------------------------------------------------------

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  read = (): LiveState => {
    this.cached ??= {
      connection: this.connection,
      zoomedIn: this.zoomedIn,
      aircraft: [...this.aircraft.values()],
      alerts: [...this.alerts.values()].sort((a, b) => Date.parse(b.t_start) - Date.parse(a.t_start)),
    };
    return this.cached;
  };

  /** Called with alerts that started just now, once each, to be read out. */
  onNewAlerts(listener: (alerts: Alert[]) => void): () => void {
    this.newAlertListeners.add(listener);
    return () => this.newAlertListeners.delete(listener);
  }

  // ---- writing ----------------------------------------------------------------------------

  setConnection(connection: Connection): void {
    if (connection !== this.connection) {
      this.connection = connection;
      this.changed();
    }
  }

  /** The map moved. Deltas that still belong to the old view are ignored until the snapshot. */
  setView(zoomedIn: boolean): void {
    this.waitingForSnapshot = true;
    if (zoomedIn !== this.zoomedIn || !zoomedIn) {
      this.zoomedIn = zoomedIn;
      if (!zoomedIn) this.aircraft.clear();
      this.changed();
    }
  }

  apply(message: ServerMessage): void {
    switch (message.type) {
      case "snapshot":
        if (!this.zoomedIn) return;
        this.waitingForSnapshot = false;
        this.aircraft = new Map(message.aircraft.map((a) => [a.icao24, a]));
        this.changed();
        return;
      case "delta":
        if (this.waitingForSnapshot) return;
        for (const id of message.removes) this.aircraft.delete(id);
        for (const a of message.upserts) this.aircraft.set(a.icao24, a);
        this.changed();
        return;
      case "alert":
        this.addAlerts([message.alert], true);
        return;
    }
  }

  /** @param announce false for alerts that were already open when the page was loaded */
  addAlerts(incoming: Alert[], announce: boolean): void {
    const fresh: Alert[] = [];
    let changed = false;
    for (const alert of incoming) {
      const known = this.alerts.get(alert.alert_id);
      if (known && !isNewer(alert, known)) continue;
      if (!known && alert.status !== "closed") fresh.push(alert);
      this.alerts.set(alert.alert_id, alert);
      changed = true;
    }
    if (!changed) return;
    if (this.alerts.size > MAX_ALERTS) this.forgetOldest();
    this.changed();
    if (announce && fresh.length > 0) this.newAlertListeners.forEach((l) => l(fresh));
  }

  /** Closed alerts go first, then the ones not heard of for longest. */
  private forgetOldest(): void {
    const byUse = [...this.alerts.values()].sort(
      (a, b) =>
        Number(b.status === "closed") - Number(a.status === "closed") ||
        Date.parse(a.t_updated) - Date.parse(b.t_updated),
    );
    for (const a of byUse.slice(0, this.alerts.size - MAX_ALERTS)) this.alerts.delete(a.alert_id);
  }

  private changed(): void {
    this.cached = null;
    this.listeners.forEach((l) => l());
  }
}

export interface Readable<T> {
  subscribe(listener: () => void): () => void;
  getSnapshot(): T;
}

/**
 * The same data, at most once per `ms`. The first change passes at once; the ones that follow
 * within `ms` are delivered together at its end, so the last state always arrives.
 */
export function throttle<T>(source: LiveStore, read: () => T, ms: number): Readable<T> {
  const listeners = new Set<() => void>();
  let value = read();
  let timer: ReturnType<typeof setTimeout> | null = null;
  let last = -Infinity;
  let stop: (() => void) | null = null;

  const publish = () => {
    timer = null;
    last = performance.now();
    value = read();
    listeners.forEach((l) => l());
  };
  const onChange = () => {
    if (timer === null) {
      const wait = ms - (performance.now() - last);
      if (wait <= 0) publish();
      else timer = setTimeout(publish, wait);
    }
  };
  return {
    subscribe(listener) {
      listeners.add(listener);
      if (!stop) {
        stop = source.subscribe(onChange);
        value = read();
      }
      return () => {
        listeners.delete(listener);
        if (listeners.size === 0) {
          stop?.();
          stop = null;
          if (timer !== null) clearTimeout(timer);
          timer = null;
        }
      };
    },
    getSnapshot: () => value,
  };
}
