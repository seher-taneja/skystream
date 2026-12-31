import { defineConfig, devices } from "@playwright/test";

// The tests run against the built page. The API is played by the tests themselves (e2e/fake-api.ts),
// so they need no backend, no OpenSky credits and no map tiles.
export default defineConfig({
  testDir: "e2e",
  forbidOnly: Boolean(process.env.CI),
  retries: process.env.CI ? 1 : 0,
  reporter: "list",
  use: { baseURL: "http://localhost:4173", trace: "retain-on-failure" },
  projects: [
    {
      name: "chromium",
      use: {
        ...devices["Desktop Chrome"],
        viewport: { width: 1280, height: 900 },
        launchOptions: {
          executablePath: process.env.CHROMIUM_PATH, // only to use a browser that is already installed
          args: ["--use-angle=swiftshader", "--enable-unsafe-swiftshader"], // WebGL without a GPU
        },
      },
    },
  ],
  webServer: {
    command: "npm run build && npm run preview -- --port 4173 --strictPort",
    url: "http://localhost:4173",
    reuseExistingServer: !process.env.CI,
  },
});
