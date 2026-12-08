# Bounded A5 + A8 bookmark lifecycle/adapter evidence (2026-12-06)

> Superseded for adoption status by the external 2026-12-06 adoption evidence: the production root now selects `BookmarksReplica.layer` (persistent), the explicit rebuild UI is reachable, and Chromium two-tab/resume/failure paths are verified. The A5/A8 mechanism and failure semantics below still describe the runtime.

Scope: persistent bookmark handlers, post-commit materialization, account-runtime projection ownership, and the explicit memory adapter. No A7 peer/resume protocol beyond reusing existing hints, no A6 destructive reset/discard UX, no journal deletion, no production default flip, no A overall claim. Core owner/schema/table/materializer and their tests were read but not edited; their stable `makeBookmarkProjection`/`ProjectionMaterializer` interfaces were used as-is.

## Candidate API

- `BookmarksReplica.layerMemory` — explicit in-memory adapter (native `EventRow` handler + `RowProjection`). Never an automatic fallback. Existing tests and the cold oracle use it.
- `BookmarksReplica.layer` — persistent candidate: journal-only native handler, reconcile-on-read, `afterWrite` materialization. Requires the account projection owner from the runtime.
- `BookmarksRuntime.BookmarkProjectionRuntime` — `{ storeId, apply, rebuild, all, get, changes, afterWrite }`; memoizes one materializer per replica over the shared account projection.
- `BrowserReplica.Owner.projection?: AccountProjection<typeof AccountProjectionVersion>` — the account runtime value passed to resource layers.
- `makeReplicaAtoms(platformFor, { indexedDb })` — explicit native factory at the composition root; `replicaAtoms` passes `IndexedDb.layerWindow`.

## Ordering and failure semantics

- Native `WriteBookmark` handler is `RowProjection.journalOnlyHandler(BookmarkRow)`: validation and set/patch/remove resolution only, no row writes.
- `ClientLifecycle.afterApply` is a no-op. It runs inside the EventLog handler before the journal commit, so it must never await materialization.
- `ClientLifecycle.afterWrite` runs after the native durable commit and awaits `apply` (owner warmed before the journal lock). A local mutation completes only after journal + rows + progress + revision.
- `ReadBookmarks` always applies/rechecks the full journal before `all`/`get`, so restart, cold projection, progress-unknown, schema, reset, and repair states cannot serve persisted rows first. The change stream emits once on mount (matching `SubscriptionRef.changes`) to avoid an empty healthy flash.
- Projection failure after a committed journal write: the journal stays committed and is never retried (no duplicate mutation). `afterWrite` is typed `Effect<void>`, so it logs the explicit cause and publishes a coarse signal; the next read fails (the query contract has no error channel, so the explicit `ProjectionError` is carried as a defect into the Atom failure). Storage errors are never converted to an empty map.
- `changes` merges materializer coarse commits, post-commit journal hints, existing recovery hints (focus/pageshow/visibility), a mount signal, and account owner session health. No keyed observer or refcount API.
- The projection journal connection opens lazily on first reconcile and closes with the replica layer scope. The account projection database opens lazily on first acquire and stays one per account runtime across resource layers.

## Tests

`test/bookmarks-projection-integration.test.ts` (new, 7 tests):

1. Explicit `layerMemory` serves the map with no IndexedDB.
2. Real `ReplicaAtom` query/mutation: empty initial success, journal-first mutation, rows + progress + revision before completion, map read.
3. Reload with deleted derived projection reconciles the durable journal before serving.
4. One projection owner shared by two replica layers opens the physical DB once; two accounts use different DBs and do not leak.
5. Projection connection killed after a journal commit: mutation succeeds, journal keeps exactly one new entry, query becomes a visible failure (not old rows).
6. Pending uploads (journal entry IDs) are unchanged across a local rebuild; rebuild re-derives rows.
7. `makeReplicaAtoms` with injected fake IndexedDB: one lazy account projection, no open before use, one open across layers, distinct projections/DBs per account.

Existing memory-path regressions were updated only to call `BookmarksReplica.layerMemory` (`browser-replica`, `bookmarks-integration`, `replica-definition-services`).

## Commands (all current)

- `pnpm typecheck` pass.
- `pnpm test` pass: 43 files, 227 tests.
- `pnpm build` pass.
- `pnpm lint` exit 0 (pre-existing warnings only; new/edited task files produce none).
- `oxfmt --check` on all touched files pass; `git diff --check` clean.

## Production LOC

Tracked additions 156 (`BookmarkHandlers` 42, `BookmarksReplica` 72, `BrowserReplica` 8, `ReplicaRuntime` 34) plus new `BookmarksRuntime.ts` 199 = 355 added, 5 removed. Test additions 672 (`bookmarks-projection-integration` 661, renamed-call diffs 11). For scale: the old published P05 stack was ~3853 net production lines; this candidate adds no digest, full identity CAS, generation registry, ledger, or second optimistic system.

## Hashes

```
49684f1e2a1711a0abbf2f0ac8486c2c2dd98271eb0ab0d954ba1ca8767a7275  src/bookmarks/BookmarksRuntime.ts
7f9f0309be890a5a906cd8b1f6503445c52b01a89515ff6f12faf19d2875f469  src/bookmarks/BookmarkHandlers.ts
2858316a9ce50cc27e8e7384425be18f04726840da2e0fd019b39c750ba71ab3  src/bookmarks/BookmarksReplica.ts
d84b4e079f87f46ad6952d2ab0f0cb03755c9911856cbb3b20539e39ad7c887a  test/bookmarks-projection-integration.test.ts
```

## Remaining hooks / risks

- **Production flip (A5/A8 completion):** `src/sync/ReplicaRuntime.ts` still selects `BookmarksReplica.layerMemory`; switching that one line to `BookmarksReplica.layer` is the candidate flip. It is deferred because `account-runtime.test.ts` drives bookmarks through `makeReplicaAtoms` without an injected IndexedDB factory, and the SSR activation test must be rechecked. The projection owner/factory plumbing is already in the root.
- **A6:** `rebuild` and reset-pending gating exist in the core/runtime, but there is no user-facing rebuild/reset UI or discard path. `apply` surfaces `ProjectionRepairRequired`/`ProjectionResetPending`; no destructive action is implemented.
- **A7:** cross-tab hints and focus/pageshow/visibility are consumed through existing `JournalHints`/`recoveryHints`; peer-hint delivery and suspended-tab resume are not separately proven here. Same-tab remote import relies on the decorated journal posting a hint after commit; the test platform mirrors that decoration.
- **A9:** no native Chromium/two-tab/IndexedDB versionchange run in this leaf. The failure test closes a connection rather than simulating `versionchange`/version-too-new.
- Remote import against the real server is exercised only by the existing memory-layer integration test; the persistent vertical has no real-server remote test yet.
