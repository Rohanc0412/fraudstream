import { defineConfig, devices } from "@playwright/test";

const ADDRESS = "http://127.0.0.1:4173";

export default defineConfig({
  testDir: "e2e",
  forbidOnly: true,
  fullyParallel: true,
  timeout: 15_000,
  // One per test: they only wait for the browser.
  workers: 4,
  reporter: "list",
  use: { ...devices["Desktop Chrome"], baseURL: ADDRESS, viewport: { width: 1440, height: 900 } },
  webServer: { command: "npm run preview", url: ADDRESS, reuseExistingServer: false },
});
