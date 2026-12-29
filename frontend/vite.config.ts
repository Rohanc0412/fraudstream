import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { loadEnv } from "vite";
import { defineConfig } from "vitest/config";

const HOST = "127.0.0.1";

export default defineConfig(({ mode }) => ({
  plugins: [react(), tailwindcss()],
  resolve: { tsconfigPaths: true },
  server: {
    host: HOST,
    // `make demo-open` opens this port, so another one must not be chosen silently.
    port: 5173,
    strictPort: true,
    proxy: {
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
    },
  },
  // Only the Playwright tests use the preview, and they answer /api themselves.
  preview: { host: HOST, port: 4173, strictPort: true, proxy: {} },
  test: {
    environment: "jsdom",
    include: ["src/**/*.test.{ts,tsx}"],
    setupFiles: "src/lib/testSetup.ts",
  },
}));
