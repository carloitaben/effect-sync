# Browser matrix and verification limits

The default `pnpm test:e2e` remains Chromium-only. To opt in to the full named matrix, use `E2E_BROWSER_MATRIX=1 pnpm test:e2e`; run one engine with `E2E_BROWSER_MATRIX=1 pnpm test:e2e -- --project=firefox` (replace with `chromium` or `webkit` as needed). The configured project names are `chromium`, `firefox`, and `webkit`. This is Playwright browser-engine coverage, not native mobile-device verification.

On this macOS arm64 host with Playwright 1.65.1, the matching Playwright browser executables are present for Chromium 159.0.8154.6, Firefox 159.0, and WebKit build 2251 (macOS 14 target). Config discovery confirms 58 tests across 16 files. No browser tests were run for this change; engine presence and discovery do not establish that the tests pass in those engines.

Use the project's existing `APP_PORT` and `E2E_PROD=1` controls as needed. On failure, the server fixture now captures per-test sync-server output automatically and attaches the last 64 KiB of server and startup-diagnostic logs. Startup failures are attached before rethrowing; credentials and environment variables are not dumped. Playwright's existing retained-on-failure trace remains enabled. E2E startup diagnostics classify fixture startup phases and readiness; they do not prove a product failure when setup fails.

Real mobile verification requires supported physical devices or device/emulator infrastructure and is not claimed by desktop browser projects or viewport/device emulation.
