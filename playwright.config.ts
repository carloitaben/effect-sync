import { defineConfig } from "@playwright/test"

const APP_PORT = Number(process.env.APP_PORT ?? 3200)
const browserProjects =
  process.env.E2E_BROWSER_MATRIX === "1"
    ? [
        { name: "chromium", use: { browserName: "chromium" as const } },
        { name: "firefox", use: { browserName: "firefox" as const } },
        { name: "webkit", use: { browserName: "webkit" as const } },
      ]
    : [{ name: "chromium", use: { browserName: "chromium" as const } }]

export default defineConfig({
  testDir: "e2e",
  timeout: 60_000,
  expect: { timeout: 10_000 },
  workers: 2,
  use: { baseURL: `http://localhost:${APP_PORT}`, trace: "retain-on-failure" },
  projects: browserProjects,
  webServer: {
    // E2E_PROD=1 runs against the production build (needed for the offline-shell test).
    command: process.env.E2E_PROD
      ? `pnpm build && PORT=${APP_PORT} pnpm start`
      : `pnpm exec vite dev --port ${APP_PORT}`,
    url: `http://localhost:${APP_PORT}`,
    reuseExistingServer: false,
    timeout: 180_000,
  },
})
