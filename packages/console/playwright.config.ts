// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { defineConfig } from "@playwright/test"
const dashboard = process.env.CELLULE_LINUX_DASHBOARD
const baseURL = dashboard ? "http://127.0.0.1:4174" : "http://127.0.0.1:5173"
export default defineConfig({
  testDir: "./tests",
  use: { baseURL, browserName: "chromium" },
  webServer: {
    command: dashboard
      ? '../../target/debug/cellule-dashboard --config "$CELLULE_LINUX_DASHBOARD"'
      : "npm run dev -- --port 5173 --strictPort",
    url: baseURL,
    reuseExistingServer: !dashboard && !process.env.CI,
  },
})
