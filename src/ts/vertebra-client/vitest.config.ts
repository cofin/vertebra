import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    coverage: {
      provider: "v8",
      reporter: ["text", "lcov", "json-summary"],
      reportsDirectory: "./coverage",
      include: ["src/**/*.{ts,tsx}"],
      exclude: ["src/**/*.d.ts", "tests/**", "dist/**", "scripts/**"],
      thresholds: {
        lines: 85,
        branches: 80,
      },
    },
  },
});
