# Bounded A4 materialization evidence (2026-12-06)

Scope: PLAN A4 revision-fenced apply/recovery plus the derived-only local rebuild core from A6. No production wiring, cross-tab lifecycle/hint protocol, reset/discard protocol, journal deletion, or bookmark default flip. Foundation A1-A3 and the quality owner pass are inputs and were not edited here.

## Candidate

- `src/replication/ProjectionMaterializer.ts` (697 lines): generic account/resource materialization seam. Reads control state first, then the full durable journal; prepares decoding/row resolution outside the write transaction; commits resource rows + progress IDs + `revision + 1` in one native `IndexedDbQueryBuilder.withTransaction`. Bounded CAS retry only. Coarse module-local `changes` stream; no-op/missing-empty publishes nothing.
- `src/bookmarks/BookmarkMaterializer.ts` (149 lines): native `BookmarkRow` EventRow adapter and `makeBookmarkProjection`. Scalar `characterId` key only; no composite mapper DSL.
- `test/bookmark-materializer-harness.ts` (322 lines): fake native IndexedDB seam, native `EventJournal.makeIndexedDb` local/remote writes, direct durable inspection, independent EventRow cold-replay oracle.
- `test/bookmark-materializer.test.ts` (553 lines): data invariants, cold-oracle parity, no-op/reopen, rebuild preservation, repair guidance, reset gate, rollback, journal failure, binding, account DB isolation.
- `test/bookmark-materializer-concurrency.test.ts` (218 lines): two service instances, shared durable databases, per-instance journal fallback locks, deliberately paused prepare, stale apply/rebuild CAS.

Production LOC: 846 (697 + 149). Old P05 controller was ~2453 lines plus adapters. This candidate has no row digest, full ledger identity, generation registry, binding token, integrity machine, reset state machine, or diagnostic ledger columns.

## Algorithm as implemented

1. Validate `resource.parse(storeId) === account` at construction.
2. `apply`: local semaphore + `journal.withLock(storeId)`, then bounded retry:
   - read `projection-meta` + `projection-progress` atomically first, capturing revision; read resource rows only when meta is absent (orphan check);
   - read the full durable journal (failure is a visible `ProjectionError("journal-read")`, never empty);
   - sort by `EventJournal.EntryIdOrder`; reject progress IDs not in the journal with `ProjectionRepairRequired("progress-unknown")`;
   - prepare missing entries with `conflictsFor(FULL journal, entry)` through the native EventRow handler; hydrate affected rows outside the write transaction; rebase patches on the staged map so patches never create rows;
   - write rows, new progress IDs, and `revision + 1` in one readwrite transaction after re-reading revision, schema version, reset pending, and epoch. Stale revision aborts and retries.
3. A valid entry that resolves to no row callback still adds progress and bumps revision; a missing-empty apply does not.
4. `rebuild`: same fence but prepares every relevant entry from an empty stage, clears only the bound namespace rows + progress, writes the derived rows/progress and increments meta revision in one transaction. Journal, pending uploads/checkpoints, offline/discard markers, account DB, bootstrap, other resources, and other account DBs are untouched.
5. Reads recheck reset-pending, schema version, durable revision vs known revision, and in-memory repair health before serving rows. Corrupt state never auto-repairs; errors say an explicit local rebuild is required.
6. If this instance already knows a revision but the meta row is lost, an explicit rebuild preserves monotonic fencing in that instance by basing the next revision on the known revision.

## RED / GREEN log

- First `pnpm typecheck` after the initial seam: RED with materializer typing errors (control table generic lookup, error-channel narrowing). Fixed with typed control-table query casts and a query-error mapping boundary.
- CAS proof: temporarily replaced the write-transaction revision check with `false && ...`.
  - `stale apply cannot overwrite a newer peer commit`: RED, B committed stale `appliedEntries: 1` instead of retrying to `0`.
  - `stale rebuild cannot commit after a reset-completion revision and epoch bump`: RED, revision 2 instead of 4.
  - Restored the check: both GREEN.
- Focused GREEN: `pnpm vitest run test/bookmark-materializer.test.ts test/bookmark-materializer-concurrency.test.ts` -> 11 tests passed.
- Full unit GREEN: `pnpm test` -> 42 files, 220 tests passed. One immediate rerun first hit an unrelated `EADDRINUSE` on a random auth-rpc test port; the next run passed all 220.
- `pnpm typecheck` pass.
- `pnpm build` pass.
- `pnpm lint` exit 0 (warnings only; the new production modules produce no warnings after cleanup).
- Touched-file format pass via `oxfmt --check` on the 5 new files. Repo-wide `pnpm format:check` exits 1 only on pre-existing `README.md`, not touched here.
- `git diff --check` clean for tracked files.

## Hashes (candidate)

```
40d50039abd52c60ded6e6c6bca395eb7e568fca5ef838927468e38c66182d27  src/replication/ProjectionMaterializer.ts
879cf15b0f72ab2cf4c1e6b5374b53575f642632e3fe7ab49cf7aed54604d9a3  src/bookmarks/BookmarkMaterializer.ts
eebc0f0a46d9cffbf6dd0c8224178712a03e4c74415d3915ad9cdad3ed9bfc9a  test/bookmark-materializer-harness.ts
d44e4d323ad70de410307afa2551fa4042f72bb8e42373408a7825e80494892e  test/bookmark-materializer.test.ts
c8f96e29a06449c9e564b88e4891d18956f6bf9331d51bcbbafa9ace84034d3f  test/bookmark-materializer-concurrency.test.ts
```

Input foundation hashes observed while quality was stable: `AccountProjection.ts 57c5dd4d...`, `AccountProjectionSchema.ts 8d6400e3...`, `BookmarkProjection.ts 1ff76d02...`, `test/account-projection.test.ts 1d294cd0...`.

## Known unverified / next leaves

- Native Chromium IndexedDB materialization and browser verification: not run here; later integration/A9.
- Production wiring: handlers still journal-only; `ClientLifecycle.afterWrite`/`afterApply`, query-mount read, owner scope, journal service, and coarse-change stream are not connected. A5/A7.
- Reset/discard protocol is not implemented; only the durable `resetPending` read/apply/rebuild gate is present. No journal deletion path exists.
- Cross-tab hint protocol and cross-tab CAS evidence in a real browser with Web Locks are later. Concurrency tests deliberately use per-instance fallback locks to prove the CAS, not Web Locks.
- No full E2E or memory-UI run; not relevant to this leaf.
- A overall is not complete; A4 and derived A6 core only.
