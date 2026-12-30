import { defineConfig } from "vitest/config";

// Some tests wait for real queues.
export default defineConfig({ test: { testTimeout: 30_000 } });
