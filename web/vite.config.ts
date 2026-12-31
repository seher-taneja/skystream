import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// In development the page and the API have different ports. Forwarding makes them one address, as
// CloudFront does in production, so the page never needs to know where the API is.
const api = process.env.SKYSTREAM_API ?? "http://localhost:8080";

export default defineConfig({
  plugins: [react()],
  server: { proxy: { "/api": api, "/ws": { target: api, ws: true } } },
  preview: { proxy: { "/api": api, "/ws": { target: api, ws: true } } },
  build: { chunkSizeWarningLimit: 1500 }, // MapLibre alone is about 1 MB
  test: { include: ["src/**/*.test.ts"] },
});
