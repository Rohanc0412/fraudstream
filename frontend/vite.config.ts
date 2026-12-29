import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { loadEnv, type ProxyOptions } from "vite";
import { defineConfig } from "vitest/config";

const HOST = "127.0.0.1";

/** Forward /api to the address in CONSOLE_API_URL. */
function forwardApi(mode: string): Record<string, ProxyOptions> {
  return {
    "/api": {
      target: loadEnv(mode, import.meta.dirname, "CONSOLE_").CONSOLE_API_URL,
      configure: (proxy) => {
        // Node holds the headers back until the first event; the browser would seem to connect
        // for up to 15 seconds.
        proxy.on("proxyRes", (_answer, _request, response) => {
          // Only after this event does the proxy copy the status and the headers of the answer.
          queueMicrotask(() => {
            response.flushHeaders();
          });
        });
      },
    },
  };
}

export default defineConfig(({ mode }) => ({
  plugins: [react(), tailwindcss()],
  resolve: { tsconfigPaths: true },
  server: {
    host: HOST,
    // `make demo-open` opens this port, so another one must not be chosen silently.
    port: 5173,
    strictPort: true,
    proxy: forwardApi(mode),
  },
  // Only the Playwright tests use the preview. playwright.config.ts sets CONSOLE_API_URL for it.
  preview: { host: HOST, port: 4173, strictPort: true, proxy: forwardApi(mode) },
  test: {
    environment: "jsdom",
    include: ["src/**/*.test.{ts,tsx}"],
    setupFiles: "src/lib/testSetup.ts",
  },
}));
