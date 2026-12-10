# Production hardening report

This report describes the current working tree, not release sign-off. Final validation is recorded in [the validation note](notes/hardening-final-validation.md): 367 tests passed and 5 skipped; typecheck, gating lint, format check, build, and diff check passed. Browser verification is blocked by host/runtime failures. See the [canonical hardening research matrix](HARDENING_RESEARCH.md) and [persistent projection contract](docs/persistent-projections.md).

## Confirmed baseline bugs fixed

- Sync status no longer refreshes a misleading `lastSyncAt` or presents upload status as full synchronization.
- Mutation diagnostics summarize safely without exposing private payload values; native operation spans use safe numeric/schemaVersion attributes.
- Explicit rebuild skips decoding orphan rows it will clear; native final-meta fault tests assert row/progress rollback and journal preservation.

## Implemented and verified behavior

- Physical account schema upgrades are explicit and append-only; semantic projection upgrades rebuild only the affected resource on lower-to-higher versions. Exact persisted read fences reject incompatible state, and explicit rebuild cannot downgrade a newer version.
- Rebuild preserves journal entries, pending uploads, remote checkpoints, identities, sibling projections, and the live Yjs document.
- Permanent upload rejection is exercised through actual native RPC authorization and registered remote observation. A rejected scalar remains pending and locally visible across scope close/reopen on the same in-memory device; server state is unchanged. This is not a disk-durability or recovery-UX guarantee.

The rejection test verifies this existing retention behavior; it does not add a production durability guarantee.

## Performance improvements and limits

The conflict index avoids unrelated-event scans while preserving native EventRow semantics. A single lookup uses the original scan because index construction regressed the measured single-lookup case; multiple lookups in one snapshot share one index. Full journal and progress reads remain O(history), and repeated same-key conflict output can remain quadratic.

Yjs production compaction uses reviewed and quality-checked bounded native fanout 64. Actual production-registry medians at 100/1,000/10,000 updates were original 1.84/18.29/1252.42 ms and current 0.90/5.98/49.12 ms. Decoded text and state vectors match; retained history bytes are unchanged. This measures Node backlog transformation, not overall browser startup or persistence.

Fake IndexedDB instrumentation observes one N-entry journal read for each warm/cold apply. At N=10,000 cold apply was 792.8 ms, warm apply 307.5 ms, rebuild 7,331.7 ms. Process memory values are point-in-time samples, not peak/browser memory. No actual 100k IndexedDB or 100k Yjs production-registry test was run; 100k microbenchmark fixtures are separate synthetic evidence.

## Already verified guarantees and boundaries

- Local journal transaction completion is not projection success, server acceptance, or OS power-loss durability.
- Rebuild is resource-local and leaves the journal, pending uploads, checkpoints, identities, sibling resources, directory cache, and live Yjs document intact.
- Status makes no inbound-completeness claim. Native EventLog has no public durable cursor; internal `entrySequence` is not a public API, and EventId is not a substitute.
- Permanent rejection has no recovery UX. Dependent Yjs rejection consequences and deletion/export/fork policy remain deferred.
- Private mode, eviction, power loss, and cross-browser behavior are not verified.

## Hypotheses and upstream opportunities

A durable exact-read-since opaque physical insertion cursor plus invalidations could avoid repeated full-journal reads; a durable epoch/replacement protocol and inbound watermark would be needed to make it safe. Upstream opportunities include a cheap journal count (`CHEAPJOURNALCOUNT`; current status polling reads the entire journal), a cheap pending count, and an inbound watermark. Full-history O(N) reads, progress scans, hot-key quadratic conflict output, and status polling remain costs. No public primitive redesign, dependency, new cache, or unsafe pruning is proposed.

## Verification state

Final checks: `pnpm test` passed (367 passed, 5 skipped); typecheck, gating lint, full format check, build, and `git diff --check` passed. `pnpm lint:effect` is non-gating and exits 1 with 11 errors, 19 warnings, and 50 informational messages; the 11 deliberate test-context errors match baseline, so it is not error-free. All five opt-in benchmarks ran separately; the standard suite intentionally skips them. See [final validation](notes/hardening-final-validation.md). Independent production code reviews passed. Latest fake IndexedDB benchmark rows use native `EventJournal.makeRemoteIdUnsafe()` per import chunk; real Yjs production-registry compaction was measured at 1252.42 ms before and 49.12 ms after fanout 64 at 10,000 updates. See [materializer benchmark notes](notes/hardening-materializer-benchmarks.md) and [Yjs benchmark notes](notes/hardening-yjs-benchmarks.md).

No browser E2E tests ran on this changeset: all three standalone Playwright engines fail before a blank page; Nitro-only development startup fails with EMFILE under Node 22 and 26; production build/server startup works, but Chromium exits with SIGTRAP before tests. No release-readiness claim is made. No mobile, private-mode, eviction, abrupt termination, or power-loss guarantee is claimed. Diagnostics still expose raw error causes; sanitized diagnostic summaries are not established.

See [HARDENING_RESEARCH.md](HARDENING_RESEARCH.md), [materializer benchmark notes](notes/hardening-materializer-benchmarks.md), [Yjs benchmark notes](notes/hardening-yjs-benchmarks.md), and [browser environment diagnosis](notes/hardening-browser-environment.md) for evidence and scope.

## Reviewable change-set ordering

1. Native physical schema migration and semantic-version rebuild behavior.
2. Materializer conflict index, transactional failure behavior, and differential tests.
3. Upload-only status and privacy-safe diagnostics/spans.
4. Bounded Yjs production compactor and its benchmark.
5. Permanent upload rejection authorization regression.
6. Documentation and benchmark evidence.

No commits, pushes, or pull requests were created during implementation and validation; publication follows separately.

## Tooling toil proposal

- A browser-runtime preflight that launches all configured engines before attempting E2E would have avoided full E2E attempts on a host where every engine fails.
- An opensrc recipe for locating pinned package source and constructing verified permalinks would avoid failed npm-name and broken-path guesses.
- A focused-test recipe should prefer `pnpm exec vitest run <path>` over `pnpm test -- <path>` to avoid forwarding the full suite.

No skills were edited; edits require user approval.
