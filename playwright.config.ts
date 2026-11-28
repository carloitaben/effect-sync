import { defineConfig } from "@playwright/test"

const APP_PORT = Number(process.env.APP_PORT ?? 3000)

export default defineConfig({
  testDir: "e2e",
  timeout: 60_000,
  expect: { timeout: 10_000 },
  workers: 2,
  use: { baseURL: `http://localhost:${APP_PORT}`, trace: "retain-on-failure" },
  webServer: {
    // E2E_PROD=1 runs against the production build (needed for the offline-shell test).
    command: process.env.E2E_PROD
      ? `pnpm build && PORT=${APP_PORT} pnpm start`
      : `pnpm dev:app --port ${APP_PORT}`,
    url: `http://localhost:${APP_PORT}`,
    reuseExistingServer: !process.env.CI,
    timeout: 180_000,
  },
})
