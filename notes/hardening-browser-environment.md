# Browser verification environment diagnosis

## Result

The dev-server startup failure is reproducibly caused by the Nitro Vite plugin. With the pinned project dependencies and Node 26.12.1, Vite starts with no plugins, with only `@vitejs/plugin-react`, and with only `@tanstack/react-start`; with only `nitro()` it exits immediately with `EMFILE: too many open files, watch`. The project's full Vite config includes Nitro, matching the original Playwright web-server failure.

This is not explained by an exhausted OS-wide file table or a Node 26.12.1-only regression: at diagnosis `kern.num_files` was 6,583 against `kern.maxfiles=122880`, and the same Nitro-only repro failed under Node 22.23.2 and Node 26.8.1. The repo's `ulimit -n` was previously measured at 1,048,576, while a direct `fs.watch` check passed. `CHOKIDAR_USEPOLLING=1` also failed in the earlier full-config Playwright startup. No package changes or project configuration changes were made.

Nitro's cached source for `3.0.260610-beta` shows `src/dev/server.ts` calling Chokidar `watch(devWatch, nitro.options.watchOptions)` (lines 115–119); its default watch options are `{ ignoreInitial: true }` (`src/config/defaults.ts`, line 42). This supports Nitro's own dev watcher as the failing code path. It does not yet isolate the exact watched paths or establish which supported Nitro/Vite configuration is the right correction, so no workaround was introduced.

## Repro and probes

| Probe                                                                                                                                                                                    | Result                                                                                                                                                                                                      |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `pnpm exec vite --config vite.config.ts --host 127.0.0.1 --port 43911 --strictPort`                                                                                                      | Immediate `EMFILE`, Node 26.12.1.                                                                                                                                                                           |
| Temporary minimal Vite configs containing no plugin, React only, TanStack Start only, or Nitro only                                                                                      | First three ready on port 43911; Nitro only immediately failed with `EMFILE`. Temporary config removed.                                                                                                     |
| Nitro-only Vite repro under Node 22.23.2 and 26.8.1                                                                                                                                      | Both failed with the same `EMFILE`.                                                                                                                                                                         |
| Existing supported production browser path: `E2E_PROD=1 E2E_BROWSER_MATRIX=0 APP_PORT=43914 pnpm exec playwright test e2e/offline-shell.spec.ts --workers=1 --retries=0 --reporter=list` | Production build and server started; browser process exited with `SIGTRAP` before the test could execute. This bypasses the dev watcher but does not provide browser verification in this host environment. |

Production Playwright launched the installed Chromium headless shell but it exited with `SIGTRAP`; its logged thermal notification error is not sufficient to diagnose why. No browser flags, TLS settings, sandbox settings, or timeout adjustments were changed.

## Cleanup and follow-up

The temporary Vite config was removed. Dev-server repro processes were terminated after the short checks; the existing unrelated PID 67193 was not signalled or modified. Playwright's own web server exited on completion. `test-results/` may have artifacts from the production browser startup failure.

Next proper step is to investigate Nitro's configured `devWatch` paths and supported `watchOptions`/plugin settings, then decide whether a narrow project config correction is warranted. Separately, production E2E needs a functioning browser host/runtime before it can verify UI behavior. The standalone public Playwright launch checks on macOS arm64 also failed for all three installed engines; details are in `notes/hardening-browser-verification.md`. No OS-level resource exhaustion was demonstrated, so there is no evidence-based request to raise system limits or change permissions.
