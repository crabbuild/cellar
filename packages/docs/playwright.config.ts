// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { defineConfig } from "@playwright/test";

export default defineConfig({
  testDir: "tests",
  outputDir: "dist/test-results",
  testMatch: "**/*.spec.ts",
  use: { baseURL: "http://127.0.0.1:8787", trace: "retain-on-failure" },
  projects: ["chromium", "firefox", "webkit"].map((name) => ({
    name,
    use: { browserName: name as "chromium" | "firefox" | "webkit" },
  })),
  workers: 3,
  // CI starts all three browser engines against a cold preview together.
  // Page creation and hydration consume the same budget as the interactions.
  timeout: process.env.CI ? 60_000 : 30_000,
  expect: { timeout: 6000 },
  webServer: {
    command: "npm run preview",
    url: "http://127.0.0.1:8787",
    reuseExistingServer: !process.env.CI,
  },
});
