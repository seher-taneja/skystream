import type { Page, WebSocketRoute } from "@playwright/test";
import type { Alert, Box, Position, ServerMessage } from "../src/live/types";

export function aircraft(icao24: string, lat: number, lon: number, more: Partial<Position> = {}): Position {
  const now = new Date().toISOString();
  return {
    icao24,
    callsign: `TST${icao24.slice(-3)}`.toUpperCase(),
    lat,
    lon,
    alt_baro_ft: 12_000,
    alt_geo_ft: null,
    gs_kt: 320,
    track_deg: 45,
    vrate_fpm: 0,
    on_ground: false,
    squawk: "1234",
    t_position: now,
    t_received: now,
    ...more,
  };
}

export function alert(icao24: string, more: Partial<Alert> = {}): Alert {
  const now = new Date().toISOString();
  return {
    alert_id: `emergency_squawk.${icao24}.1`,
    kind: "emergency_squawk",
    severity: "high",
    status: "open",
    icao24,
    callsign: "SWA2112",
    t_start: now,
    t_updated: now,
    lat: 32,
    lon: -97,
    reason: "Transponder squawk 7700 (general emergency) in 2 consecutive reports.",
    ...more,
  };
}

/** Plays the SkyStream API: answers each viewport with a snapshot of `inView`. */
export class FakeApi {
  inView: Position[] = [];
  openAlerts: Alert[] = [];
  readonly views: Box[] = [];
  readonly received: { type: string }[] = [];
  connections = 0;
  accept = true;
  private socket: WebSocketRoute | null = null;

  async install(page: Page): Promise<void> {
    await page.route("https://tiles.openfreemap.org/**", (route) =>
      route.fulfill({
        json: {
          version: 8,
          sources: {},
          layers: [{ id: "b", type: "background", paint: { "background-color": "#e6ecef" } }],
        },
      }),
    );
    await page.route("**/api/v1/alerts?status=open", (route) => route.fulfill({ json: this.openAlerts }));
    await page.routeWebSocket("**/ws/live", (ws) => {
      this.connections++;
      if (!this.accept) return void ws.close();
      this.socket = ws;
      ws.onMessage((text) => {
        const message = JSON.parse(String(text)) as { type: string; bbox: Box };
        this.received.push(message);
        if (message.type === "viewport") {
          this.views.push(message.bbox);
          this.send({ type: "snapshot", aircraft: this.inView, server_time: new Date().toISOString() });
        }
      });
    });
  }

  send(message: ServerMessage): void {
    this.socket?.send(JSON.stringify(message));
  }

  delta(upserts: Position[], removes: string[] = []): void {
    this.send({ type: "delta", upserts, removes, server_time: new Date().toISOString() });
  }

  drop(): void {
    void this.socket?.close();
  }
}
