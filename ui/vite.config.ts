import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

// A single config drives both the Vite dev/build pipeline and the vitest test
// runner (jsdom, globals) so the SPA and its unit tests share one toolchain.
//
// The dev server proxies `/auth` and `/ws` to a local `harness-server` on the
// default port (8765) so the browser can talk to the runtime same-origin — the
// axum server ships no CORS layer on purpose (§13 keeps it single-origin /
// behind a reverse proxy in production).
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/auth": { target: "http://127.0.0.1:8765", changeOrigin: true },
      "/ws": { target: "http://127.0.0.1:8765", ws: true, changeOrigin: true },
    },
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
  },
  test: {
    globals: true,
    environment: "jsdom",
    setupFiles: ["./test/setup.ts"],
    include: ["test/**/*.test.{ts,tsx}"],
  },
});
