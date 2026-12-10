# Hardening integration checks

## Commands

- `pnpm test` — initial run failed: 61 files passed, 1 skipped; 3 tests failed (356 passed, 3 skipped). The account-runtime failure was a fixture mismatch: its helper set `schemaVersion` to 999 and asked explicit rebuild to downgrade, which is forbidden. Replaced that with a missing meta row while rows/progress remain. The directory-runtime test observed fetch invocation before async snapshot application; now waits on the state ref deterministically. Directory-cache expected physical version 1 but received 2.
- `pnpm exec vitest run test/directory-cache.test.ts` — passed: 16 tests. Updated the stale physical-version assertion from 1 to 2; `AppProjectionVersion` is physical version 2.
- `pnpm exec vitest run test/account-runtime.test.ts test/directory-runtime.test.ts` — passed: 44 tests after the fixture/race corrections.
- `pnpm test` — passed: 64 files passed, 1 skipped; 360 passed, 3 skipped.
- `pnpm typecheck` — passed.
- `pnpm lint` — passed with existing non-gating Effect diagnostics (77 reported by the repo baseline).
- `pnpm format:check` — failed: formatter flagged `HARDENING_RESEARCH.md`, four notes files, `ProjectionMaterializer.ts`, and six newly added test files. No broad formatting run was applied; several flagged files are in active worker scope. The three changed tests and this note pass a targeted `oxfmt --check`.
- `pnpm build` — passed. Build emitted existing dependency directive warnings and noted port 3000 was in use; no E2E or dev server was started.
- `git diff --check` — passed.

## Follow-up

The initial account-runtime failure did not demonstrate a production regression; the test requested forbidden downgrade behavior. Its revised same-version repair scenario passes. The directory-runtime failure was a test race between fetch invocation and snapshot application; its revised assertion waits for the state ref. Both focused tests and the full suite pass.
