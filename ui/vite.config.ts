import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

// A single config drives both the Vite dev/build pipeline and the vitest test
// runner (jsdom, globals) so the SPA and its unit tests share one toolchain.
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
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
