import type { LiveStore } from "./store";
import type { Alert, Box } from "./types";
import { parseMessage } from "./types";

const FIRST_RETRY_MS = 1_000;
const LONGEST_RETRY_MS = 30_000;
/** The server pings every 15 s. After this much silence the connection is dead. */
const SILENCE_MS = 40_000;
const DELAY_REPORT_MS = 10_000;
const DELAYS_PER_REPORT = 20;

/** 1, 2, 4 ... 30 s, each shortened by a random part so that browsers don't all return at once. */
export function retryDelay(attempt: number, random: () => number = Math.random): number {
  const longest = Math.min(FIRST_RETRY_MS * 2 ** attempt, LONGEST_RETRY_MS);
  return longest / 2 + (longest / 2) * random();
}

/** Keeps one WebSocket open, and puts what it says into the store. */
export class LiveConnection {
  private socket: WebSocket | null = null;
  private box: Box | null = null;
  private attempt = 0;
  private retry: ReturnType<typeof setTimeout> | undefined;
  private silence: ReturnType<typeof setTimeout> | undefined;
  private report: ReturnType<typeof setInterval> | undefined;
  private delays: number[] = [];
  private seen = 0;
  private running = false;
  private alertsLoaded = false;

  constructor(
    private readonly store: LiveStore,
    private readonly url: string,
  ) {}

  start(): void {
    this.running = true;
    this.report = setInterval(() => this.reportDelays(), DELAY_REPORT_MS);
    this.connect();
  }

  stop(): void {
    this.running = false;
    clearTimeout(this.retry);
    clearTimeout(this.silence);
    clearInterval(this.report);
    this.socket?.close();
    this.socket = null;
  }

  /** Null when the map shows too much of the world. */
  look(box: Box | null): void {
    this.box = box;
    this.store.setView(box !== null);
    this.sendView();
  }

  private sendView(): void {
    if (this.box) this.send({ type: "viewport", bbox: this.box });
  }

  private send(message: object): void {
    if (this.socket?.readyState === WebSocket.OPEN) this.socket.send(JSON.stringify(message));
  }

  private connect(): void {
    const socket = new WebSocket(this.url);
    this.socket = socket;
    this.expectNews(socket);
    socket.onopen = () => {
      this.store.setConnection("live");
      this.store.setView(this.box !== null); // wait for the snapshot of the new connection
      this.sendView();
      void this.loadOpenAlerts();
    };
    socket.onmessage = (event: MessageEvent<string>) => {
      if (socket === this.socket) this.receive(socket, event.data);
    };
    socket.onclose = () => this.lost(socket);
  }

  /** Runs once per socket, whether it closed properly or just went silent. */
  private lost(socket: WebSocket): void {
    if (socket !== this.socket) return;
    this.socket = null;
    clearTimeout(this.silence);
    this.store.clock.onDisconnect();
    if (!this.running) return;
    this.store.setConnection("reconnecting");
    this.retry = setTimeout(() => this.connect(), retryDelay(this.attempt++));
  }

  /** A laptop that slept can keep a dead socket that never reports it is closed. */
  private expectNews(socket: WebSocket): void {
    clearTimeout(this.silence);
    this.silence = setTimeout(() => {
      this.lost(socket);
      socket.close();
    }, SILENCE_MS);
  }

  private receive(socket: WebSocket, text: string): void {
    const now = Date.now();
    this.expectNews(socket);
    this.attempt = 0;
    const message = parseMessage(text);
    if (!message) return;
    const { clock } = this.store;
    if (message.type === "ping") {
      this.send({ type: "pong", server_time: message.server_time });
      clock.onPing(message.server_time, message.round_trip_ms, now);
    } else if (message.type === "error") {
      console.warn("SkyStream API:", message.message);
    } else {
      if (message.type !== "alert") clock.onServerTime(message.server_time, now);
      if (message.type === "delta") {
        const filled = new Set(message.filled);
        for (const a of message.upserts) {
          if (!filled.has(a.icao24)) this.measure(Date.parse(a.t_received), now);
        }
      }
      this.store.apply(message);
    }
  }

  /**
   * Keeps at most 20 delays per report, each equally likely to be chosen (reservoir sampling), so
   * the first aircraft of a large update are not favoured. It is a sample, not every report.
   */
  private measure(receivedByServer: number, now: number): void {
    const offset = this.store.clock.preciseOffset();
    if (offset === null) return;
    const delay = Math.max(0, now - offset - receivedByServer);
    this.seen++;
    if (this.delays.length < DELAYS_PER_REPORT) {
      this.delays.push(delay);
    } else {
      const slot = Math.floor(Math.random() * this.seen);
      if (slot < DELAYS_PER_REPORT) this.delays[slot] = delay;
    }
  }

  private reportDelays(): void {
    if (this.delays.length > 0) this.send({ type: "delays", delays_ms: this.delays });
    this.delays = [];
    this.seen = 0;
  }

  /** Alerts that opened before we connected, or while we were away. */
  private async loadOpenAlerts(): Promise<void> {
    try {
      const response = await fetch("/api/v1/alerts?status=open");
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      this.store.addAlerts((await response.json()) as Alert[], this.alertsLoaded);
      this.alertsLoaded = true;
    } catch (error) {
      console.warn("could not load the open alerts; new ones still arrive live:", error);
    }
  }
}
