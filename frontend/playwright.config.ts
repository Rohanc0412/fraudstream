import { defineConfig, devices } from "@playwright/test";

import { API_ADDRESS, CONSOLE_URL } from "./e2e/reviewBackend";

const ADDRESS = "http://127.0.0.1:4173";

export default defineConfig({
  testDir: "e2e",
  forbidOnly: true,
  fullyParallel: true,
  timeout: 15_000,
  // One per test: they only wait for the browser.
  workers: 4,
  reporter: "list",
  use: {
    ...devices["Desktop Chrome"],
    baseURL: CONSOLE_URL ?? ADDRESS,
    viewport: { width: 1440, height: 900 },
    // Kept in test-results/, which CI uploads.
    screenshot: "only-on-failure",
    trace: "retain-on-failure",
  },
  webServer: CONSOLE_URL
    ? undefined
    : {
        command: "npm run preview",
        url: ADDRESS,
        reuseExistingServer: false,
        env: { CONSOLE_API_URL: API_ADDRESS },
      },
});
