import { AxeBuilder } from "@axe-core/playwright";
import type { Page } from "@playwright/test";
import { expect, test } from "@playwright/test";
import { aircraft, alert, FakeApi } from "./fake-api";

let api: FakeApi;

test.beforeEach(async ({ page }) => {
  api = new FakeApi();
  api.inView = [
    aircraft("a00001", 32, -97, { callsign: "AAL100", alt_baro_ft: 34_000 }),
    aircraft("a00002", 31.5, -96, { callsign: "SWA42", alt_baro_ft: 3_000 }),
    aircraft("a00003", 32.5, -98, { callsign: null, alt_baro_ft: null, on_ground: true }),
  ];
  await api.install(page);
});

async function open(page: Page) {
  await page.goto("/");
  await expect(page.locator(".map-canvas")).toHaveAttribute("data-ready", "true");
  await expect(rows(page)).toHaveCount(api.inView.length);
}

const rows = (page: Page) => page.locator("tbody tr");
const flights = (page: Page) => page.locator("tbody th button").allTextContents();

test("aircraft appear in the table, move, and disappear", async ({ page }) => {
  await open(page);
  await expect(page.getByText("Live", { exact: true })).toBeVisible();
  await expect(rows(page).first()).toContainText("A00003"); // no callsign: its address
  api.delta([aircraft("a00004", 32, -96.5, { callsign: "UAL9" })], ["a00002"]);
  await expect(page.getByRole("button", { name: "UAL9" })).toBeVisible();
  await expect(page.getByRole("button", { name: "SWA42" })).toHaveCount(0);
});

test("aircraft are drawn on the map: clicking one shows its details", async ({ page }) => {
  await open(page);
  const box = await page.locator(".map-canvas").boundingBox();
  if (!box) throw new Error("no map");
  await expect(async () => {
    await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2); // 32, -97 is the centre
    await expect(page.getByLabel("Selected aircraft")).toContainText("AAL100", { timeout: 500 });
  }).toPass();
  await expect(page.getByLabel("Selected aircraft")).toContainText("34,000 ft");
});

test("a new alert is announced once, logged, and updated in place", async ({ page }) => {
  api.openAlerts = [alert("b00001", { callsign: "OLD1", kind: "holding", severity: "low" })];
  await open(page);
  const spoken = page.getByTestId("new-alerts");
  await expect(page.locator(".alert")).toHaveCount(1);
  await expect(spoken).toBeEmpty(); // it was open before we came: listed, not announced

  api.send({ type: "alert", alert: alert("a00001") });
  await expect(spoken).toHaveAttribute("aria-live", "assertive");
  await expect(spoken).toHaveText(
    "Emergency code alert: SWA2112. Transponder squawk 7700 (general emergency) in 2 consecutive reports.",
  );
  await expect(page.locator(".alert")).toHaveCount(2);

  const later = new Date(Date.now() + 60_000).toISOString();
  api.send({ type: "alert", alert: alert("a00001", { status: "closed", t_updated: later }) });
  await expect(page.locator(".alert.closed")).toHaveCount(1);
  await expect(page.locator(".alert")).toHaveCount(2);
  await expect(spoken.locator("p")).toHaveCount(1);
});

test("an alert far away can be shown on the map", async ({ page }) => {
  await open(page);
  api.inView = [aircraft("e00001", 47.4, -122.3, { callsign: "ASA5" })];
  api.send({ type: "alert", alert: alert("e00001", { callsign: "ASA5", lat: 47.4, lon: -122.3 }) });
  await page.getByRole("button", { name: "Show on map: ASA5" }).click();
  await expect(page.getByLabel("Selected aircraft")).toContainText("12,000 ft");
  const [west = 0, south = 0, east = 0, north = 0] = api.views.at(-1) ?? [];
  expect((west + east) / 2).toBeCloseTo(-122.3, 1);
  expect((south + north) / 2).toBeCloseTo(47.4, 0);
});

test("zooming out too far asks to zoom in, and one button brings the aircraft back", async ({ page }) => {
  await open(page);
  const out = page.getByRole("button", { name: "Zoom out" });
  await out.click();
  await out.click();
  await expect(page.getByText("Zoom in to see aircraft")).toBeVisible();
  await expect(rows(page)).toHaveCount(0);
  await expect(page.getByText("Zoom in on the map to list aircraft.")).toBeVisible();

  await page.getByRole("button", { name: "Zoom in", exact: true }).last().click();
  await expect(rows(page)).toHaveCount(3);
  await expect(page.getByText("Zoom in to see aircraft")).toBeHidden();
  for (const [west, south, east, north] of api.views) {
    expect(east - west).toBeLessThanOrEqual(10);
    expect(north - south).toBeLessThanOrEqual(10);
  }
});

test("everything works with only a keyboard", async ({ page }) => {
  await open(page);
  const map = page.locator("canvas.maplibregl-canvas");
  await map.focus();
  const before = api.views.length;
  await page.keyboard.press("ArrowRight");
  await expect.poll(() => api.views.length).toBeGreaterThan(before);
  const [first, last] = [api.views[before - 1], api.views.at(-1)];
  expect(last?.[0]).toBeGreaterThan(first?.[0] ?? 0); // the map moved east

  await page.getByRole("button", { name: /^Altitude/ }).focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("columnheader", { name: /^Altitude/ })).toHaveAttribute("aria-sort", "ascending");
  expect(await flights(page)).toEqual(["A00003", "SWA42", "AAL100"]);
  await page.keyboard.press("Enter");
  expect(await flights(page)).toEqual(["AAL100", "SWA42", "A00003"]);

  await page.getByRole("button", { name: "SWA42" }).focus();
  await page.keyboard.press("Space");
  await expect(page.getByLabel("Selected aircraft")).toContainText("SWA42");
  api.delta([aircraft("a00002", 31.6, -96, { callsign: "SWA42", alt_baro_ft: 40_000 })]);
  await expect(rows(page).first()).toContainText("SWA42"); // the row moved to the top ...
  await expect(page.getByRole("button", { name: "SWA42" })).toBeFocused(); // ... with the focus
});

test("search and pages", async ({ page }) => {
  api.inView = Array.from({ length: 120 }, (_, i) =>
    aircraft(`c${String(i).padStart(5, "0")}`, 31 + (i % 10) / 10, -98 + i / 60, {
      callsign: `UAL${String(i).padStart(3, "0")}`,
    }),
  );
  await page.goto("/");
  await expect(page.getByText("Page 1 of 3 (120 aircraft)")).toBeVisible();
  await expect(rows(page)).toHaveCount(50);
  await page.getByRole("button", { name: "Next" }).click();
  await page.getByRole("button", { name: "Next" }).click();
  await expect(rows(page)).toHaveCount(20);
  await expect(page.getByRole("button", { name: "Next" })).toBeDisabled();
  await page.getByLabel("Search").fill("ual 07");
  await expect(page.getByText("Page 1 of 1 (10 aircraft)")).toBeVisible();
  await page.getByLabel("Search").fill("zzz");
  await expect(page.getByText("No aircraft in view match “zzz”.")).toBeVisible();
});

test("a lost connection is shown and comes back by itself", async ({ page }) => {
  await open(page);
  api.accept = false;
  api.drop();
  await expect(page.getByText("Connection lost, trying again")).toBeVisible();
  await expect(rows(page)).toHaveCount(3); // the last known state stays
  api.accept = true;
  api.inView = [aircraft("d00001", 32, -97, { callsign: "NEW1" })];
  await expect(page.getByRole("button", { name: "NEW1" })).toBeVisible({ timeout: 10_000 });
  await expect(rows(page)).toHaveCount(1);
});

test("pings are answered and delays reported", async ({ page }) => {
  await open(page);
  const ping = (round_trip_ms?: number) =>
    api.send({ type: "ping", server_time: new Date().toISOString(), round_trip_ms });
  ping();
  ping(4);
  await expect.poll(() => api.received.filter((m) => m.type === "pong").length).toBe(2);
  api.delta([aircraft("a00001", 32, -97)]);
  await expect
    .poll(() => api.received.find((m) => m.type === "delays"), { timeout: 15_000 })
    .toMatchObject({ delays_ms: [expect.any(Number)] });
});

test("aircraft still show when the map tiles are unavailable", async ({ page }) => {
  await page.route("https://tiles.openfreemap.org/**", (route) => route.abort());
  await open(page);
  await expect(page.getByText("Background map unavailable")).toBeVisible();
});

test("the table and alerts work in a browser without WebGL", async ({ page }) => {
  await page.addInitScript(() => {
    HTMLCanvasElement.prototype.getContext = () => null;
  });
  await page.goto("/");
  await expect(rows(page)).toHaveCount(3);
  await expect(page.getByText("This browser cannot show the map.")).toBeVisible();
});

for (const width of [1280, 375]) {
  test(`no accessibility violations at ${width} px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 900 });
    api.inView.push(
      aircraft("a00009", 32.2, -97.3, { t_position: new Date(Date.now() - 400_000).toISOString() }), // greyed out
    );
    await open(page);
    api.send({ type: "alert", alert: alert("a00001") });
    api.send({ type: "alert", alert: alert("a00002", { kind: "holding", severity: "low", status: "closed" }) });
    await page.getByRole("button", { name: "SWA42" }).click();
    await expect(page.locator(".alert")).toHaveCount(2);
    const { violations } = await new AxeBuilder({ page })
      .withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "best-practice"])
      .analyze();
    expect(violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target).join(" | ")}`)).toEqual([]);
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
    expect(overflow).toBeLessThanOrEqual(0);
  });
}
