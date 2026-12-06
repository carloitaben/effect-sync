# Persistent browser materialization

Status: P00, P01, P02, and P03a are complete. P01 was executed in an isolated worktree under explicit local authorization, recovered byte-exact after that worktree was cleaned into `/Users/carloitaben/Desktop/effect-sync-persistent-projections` on `persistent/p01-effect-probe-recovered`, and independently approved (report §7.16). P02 is implemented on `persistent/p02-bookmark-materialization` as an experimental, test-selected bookmark slice, independently approved (report §7.17), and published as a draft PR based on the P01 branch. P03a is implemented on `persistent/p03a-durable-progress` (based on P02) as the durable protocol/recovery checkpoint, independently approved (report §7.18), and published as a draft PR based on the P02 branch; it is not production-wired, no merge is authorized, and L acceptance remains partial because physical retained-history shrink is unsupported and blocked. P03b is next; P03b and P03c are not started. P02 durable evidence is in `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/p02-final-2026-12-06/`; P03a durable evidence is in `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/p03a-final-2026-12-06/`. The plan's substantive scope and checkpoints are unchanged.

## 1. Goal and scope

Introduce a reusable, persistent, schema-backed, reactive browser projection strategy using native Effect IndexedDB, integrated with the existing Model, Mutation, Query, Definition, BrowserReplica, ReplicaAtom, ServerStore, and SyncServer programming model.

The durable EventJournal remains authoritative replicated history. EventRow retains structured conflict resolution, Yjs retains collaborative text semantics, and Effect Atom remains the UI-facing reactive system. Browser topology remains one EventLog per tab with BroadcastChannel as the cross-tab baseline.

**User-confirmed scope amendment:** all existing browser structured domain projections migrate, including preferences. Bookmarks is the first production vertical; character scalars, outfits, initialization provenance, directory snapshot/overlays, and inactive directory reads follow. This intentionally overrides the original prompt's optional migration scope, particularly its permission to leave preferences in memory. Measurements still determine the simplest safe implementation and expose tradeoffs; consistency alone is not performance evidence.

Y.Doc instances, editor interaction state, runtime lifecycle, connection status, subscriptions, diagnostics, and other genuinely ephemeral state stay in memory. Lightweight memory projection implementations remain supported as a Layer choice for other domains, tests, and non-browser platforms.

No speculative rewrite of replication. Preserve journal names, identity formats, store IDs, native event schemas, authorization, remote checkpoints, compaction, pending work, offline behavior, and existing public contracts wherever possible.

## 2. Baseline and evidence discipline

The previous plan reports `HEAD = main = origin/main = faf7cd4` (`Treat authorization query failures as defects`), Effect and platform-browser 4.1.5, 194 passing tests across 39 files, passing typecheck/build, advisory lint warnings, and a pre-existing README format failure. These are historical, unverified claims in this revision, not current baseline or acceptance evidence. No E2E evidence is inherited.

The primary checkout contains substantial modified and untracked work. Do not overwrite, discard, copy, or classify that work as obsolete. Execution must identify the intended latest source revision, inspect its hardening changes, and establish a fresh baseline in an isolated worktree without altering the user's checkout. A freshly fetched `main` is a candidate baseline, not permission to ignore newer intended work. Record the chosen SHA, dependency lockfile, environment, commands, results, and any excluded work. Ask only if the intended source cannot be established safely.

Before implementation:

- Inspect the latest Model, Mutation, Query, Definition, BrowserReplica, ReplicaAtom, Replica, JournalReplay, projection implementations, applied tracking, journal storage/identity, notification infrastructure, EventLog handler transactions, directory snapshots/overlays/local readers, activation/disposal, synchronization status, rejection/recovery, compaction, compatibility, and integration tests.
- Identify what is durable, reconstructed, duplicated across tabs, dependent on journal opening/replay, reactive-only state, workaround infrastructure for nonpersistent projections, and intrinsic EventLog machinery that must remain.
- Run existing typecheck and tests, plus build/lint/format checks and relevant browser tests. Record pre-existing failures without treating changed-file regressions as baseline exemptions.
- Revalidate all dependency-source assertions below against the exact installed version. No historical source observation is a verified runtime guarantee.

## 3. Decisions, hypotheses, and non-goals

### Required constraints

- Keep native EventLog and the existing EventJournal. Projections are recoverable derived state, never independent replication authority.
- Use native IndexedDbTable, IndexedDbVersion, IndexedDbDatabase, IndexedDbQueryBuilder, and Reactivity where their verified capabilities fit.
- Preserve instant local editing. Start with immediate materialization after durable commit and measure it before adding complexity. A minimal existing transient view may remain if measurements require it; do not build a second general optimistic system.
- Reuse existing scoped BroadcastChannel/lifecycle infrastructure; distinguish journal wakeups from committed projection invalidations.
- Domain adoption should primarily require a table/index definition and a Layer. Generic infrastructure owns progress, coordination, recovery, database lifecycle, notifications, and invalidation.
- No Dexie initially, SQLite WASM, OPFS, mandatory worker, SharedWorker, leader election, Effect Cluster, custom sync engine, replacement EventRow/CRDT, SQL abstraction, ORM, range-tracking engine, transport protocol, server database, or major UI rewrite.
- Do not publish packages or open upstream PRs. A fundamental native limitation must be demonstrated and documented before considering Dexie or another scope change.

### Initial hypotheses, not settled APIs

- Prefer Level B: existing journal with incremental durable materialization. Compare Level A (rebuildable cache) and Level C (shared journal/projection transaction); do not force Level C or replace the journal prematurely.
- An account-scoped projection database, namespaced by application/server/account and resource, is promising for indexed cross-resource queries. Validate against alternatives before fixing the boundary.
- Exact applied IDs are one candidate for progress, not a mandated ledger or sufficient compaction solution. Investigate native cursors, generations, snapshots, and recovery identities first.
- Resource-scoped Web Locks plus IndexedDB transactions are candidates for coordination. Evaluate existing journal locks and native transaction guarantees; an in-memory semaphore is not cross-tab coordination.
- An explicit post-commit signal may be needed. Verify local and remote journal APIs before introducing a `JournalDurability` service or wrapper.
- Existing invalidation-based queries may suffice. Compare them with native reactive streams and explicit query keys before changing Query or ReplicaAtom.
- Add `fake-indexeddb` as a development-only dependency if useful; it does not prove browser transaction timing or cross-tab behavior.

## 4. Historical inventory to revalidate

These source pointers are from the previous plan, not a substitute for inspecting the selected execution revision.

| Area                    | Source pointers                                                                                 | Intended treatment                                                                                 |
| ----------------------- | ----------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| Public declarations     | `src/replication/{Model,Mutation,Query,Definition}.ts`                                          | Preserve schemas, inference, composition, and contracts.                                           |
| Browser graph/lifecycle | `src/replication/{BrowserReplica,Replica,ReplicaAtom}.ts`                                       | Scope database/materialization/subscriptions; preserve runtime topology and atom identities.       |
| Replay/projections      | `src/replication/{JournalReplay,RowProjection}.ts`                                              | Separate persistent structured materialization from memory/Yjs/sync consumers.                     |
| Journal/platform/status | `src/sync/{BrowserPlatform,JournalHints}.ts`, `src/replication/{ReplicaPlatform,SyncStatus}.ts` | Preserve identity, durability, pending work, checkpoints, and recovery policy.                     |
| Bookmarks               | `src/bookmarks/{Bookmarks,BookmarkHandlers,BookmarksReplica}.ts`                                | First persistent EventRow vertical; retain events, mutations, queries, auth, UI.                   |
| Preferences             | `src/preferences/{Preferences,PreferencesHandlers}.ts`                                          | Mandatory migration; persist explicit assignments, apply current defaults at read time.            |
| Character               | `src/character/{Character,CharacterHandlers,ScalarProjection}.ts`                               | Persist scalars, outfits, and journal-backed initialization/removal provenance.                    |
| Directory               | `src/directory/{Client,Runtime,LocalProjection}.ts`                                             | Persist structured cache and simplify inactive reads without weakening membership authority.       |
| Yjs                     | `src/sync/YjsEventLogBridge.ts`, character handlers                                             | Preserve capture, incremental updates, origins, retries, flush, offline/cross-tab/remote behavior. |
| Server                  | `src/replication/{ServerStore,SyncServer}.ts`, `src/server/*`                                   | Preserve existing server projections, authorization, rejection, and revocation.                    |
| Verification            | `test/harness.ts`, `test/**`, `e2e/**`                                                          | Reuse current hardening and integration coverage.                                                  |

Inventory actual models before defining tables. The historical `main` inventory had no blocks domain; do not invent one or automatically adopt an untracked spike. Reconcile any newer intended models with the selected baseline.

## 5. Execution checkpoints

Checkpoints describe bounded work, not a mandatory ten-PR linear stack. Reorder or combine them when evidence supports a smaller vertical. Preserve any independently established user workflow requirements. This plan does not itself authorize publication; the P01 status line records the explicit authorization for that completed checkpoint only. Do not hold the bookmark feasibility experiment behind speculative infrastructure for every domain.

All checkboxes start unchecked. Completion requires implementation where applicable, verification, recorded evidence, and review of correctness/regressions. A skipped conditional technique is documented, not falsely marked implemented.

### P00 — Current architecture and baseline

- [x] Establish the latest intended source and isolated execution worktree; preserve all unrelated work. — `persistent/p01-effect-probe` in `/private/var/folders/t5/tmtpscgs6xnbngttgk7gkkv00000gp/T/opencode/persistent-materialization-p01/worktree` at `faf7cd4dc75517684a38e578c177bb1624d5fa73`; remote `main` matched `HEAD` at setup. The original `spike/character-blocks` checkout, its worktrees, and its stashes were left untouched.
- [x] Complete the inventory and seven state/infrastructure distinctions in section 2. — See `PERSISTENT_MATERIALIZATION_REPORT.md` sections 2–4.
- [x] Run baseline tests/typecheck and applicable repository checks; record failures and evidence attribution. — 194 tests/39 files pass, typecheck and build pass, lint exits 0 with 284 advisory warnings, `README.md` alone fails `format:check`, `git diff --check` clean, E2E 34 pass + 1 production-only skip, and that production `offline-shell` case passes separately. Report section 5.
- [x] Create the architecture report early enough to capture research before committing to a storage protocol. — `PERSISTENT_MATERIALIZATION_REPORT.md` recorded P00 scope at the end of P00; P01 findings are appended in section 7.

### P01 — Inspect exact Effect source and probe native capabilities

Load the dependency-source skill before reading dependency internals; use the approved source checkout rather than `node_modules`. Record exact package versions, lockfile resolution, source references, and unstable API boundaries.

- [x] P01 checkpoint complete — independent review approved the nine-file research/probe candidate with no correctness blocker. Evidence: 41 files / 212 unit tests, 18 focused unit probes, 11 focused Chromium probes (reviewer cold 2/2 full-spec 11/11; implementer 6/6 full cold and 8/8 minimal cold), full dev E2E 45 passed / 1 skipped on rerun after a known baseline `identity-lock` sign-in timeout that passed alone, production offline 1 passed, typecheck/build/lint pass, and the inherited `README.md`-only `format:check` failure remains unwaived. Report §7.14–§7.16; durable evidence under `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/`. P02 completion is recorded below in this section.
- [x] Inspect IndexedDb, IndexedDbTable, IndexedDbVersion, IndexedDbDatabase, IndexedDbQueryBuilder, BrowserKeyValueStore, BrowserPersistence, BrowserStream, Reactivity, EventJournal, EventLog, EventRow, and EventLog.HandlerTransaction. — Report §7.2.
- [x] Inspect relevant Scope, Layer, acquireRelease, Stream.callback, Queue, PubSub, Schema, and Atom implementations; explain how they affect ownership, interruption, subscription establishment, decoding, and UI integration. — Report §7.2.
- [x] Verify table schemas, primary/secondary/compound indexes, indexed filters, selection/pagination, inserts/updates/upserts/deletes, schema encoding/decoding, errors, reactive queries/queues, keys, batching, and multi-store transactions against actual signatures. — Report §7.3, §7.8; fake and Chromium probes.
- [x] Verify transaction context propagation, nesting, scheduler integration including PreventSchedulerYield if present, legal operations during the auto-commit window, failure/interruption rollback, commit/durability completion, and invalidation timing. Scheduler-yield prevention is not permission for arbitrary async Effects inside a transaction. — Report §7.4, §7.8; fake and Chromium probes.
- [x] Inspect connection acquisition/release, blocked opens, versionchange, close, upgrade, delete, and rebuild behavior. Add a scoped workaround only for a demonstrated native gap. — Report §7.5, §7.8; Chromium lifecycle probes. No production workaround added.
- [x] Inspect Reactivity.invalidate, invalidateUnsafe, mutation, query, stream, registerUnsafe, and withBatch where present. Establish the exact key-matching semantics and query builder registry ownership. — Report §7.6, §7.8; fake and cross-tab browser probes.
- [x] Inspect local/remote journal commit boundaries, changes subscriptions, HandlerTransaction, conflict lookup, physical insertion versus logical ordering, pending inspection, compaction, replacement/reset, and available bounded/incremental reads. — Report §7.7; fake journal probe.
- [x] Probe native operations, multi-store rollback, nested/interrupted transactions, lifecycle, and reactivity in unit tests and real browsers. Distinguish fake IndexedDB evidence from actual browser behavior. — Report §7.8, §7.12; `test/effect-indexeddb-probes.test.ts`, `test/effect-journal-probes.test.ts`, `e2e/effect-indexeddb.spec.ts`.
- [x] Document what native Effect supplies, what is absent, what existing infrastructure it replaces, and what remains custom. Compare Levels A/B/C and select the simplest correct initial protocol. — Report §7.9–§7.11; recommendation only, no P02 implementation.

Stop and document a limitation if native APIs cannot meet a required guarantee. Do not silently fork Effect or replace the journal. Research may precede the database implementation; do not force code before the correctness model is known.

### P02 — Minimal native foundation and durable bookmark feasibility slice

P02 is implemented as an **experimental, test-selected bookmark slice** on `persistent/p02-bookmark-materialization`. It is not wired into `BookmarksReplica.layer`, `ReplicaRuntime.bookmarks`, `useBookmarks`, or the production UI, and it is committed and published as a draft PR based on `persistent/p01-effect-probe-recovered`; no merge or production adoption is authorized. Evidence: `src/replication/Projection.ts` (generic seam), `src/bookmarks/BookmarkProjection.ts` (domain table/version/EventRow materializer), `src/bookmarks/BookmarkProjectionReplica.ts` (experimental composition + awaited post-commit reconcile), `src/bookmarks/BookmarkProjectionHandlers.ts` (journal-only write + projection read), `test/bookmark-projection.test.ts` (19 fake-IndexedDB tests), `e2e/bookmark-projection-probe.ts` / `e2e/bookmark-projection.spec.ts` (Chromium, 2 probes). Report §7.17; final independent evidence in `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/p02-final-2026-12-06/`. Individual items are checked; production adoption and P03a–P03c gates remain open.

- [x] P02 checkpoint complete — independent review approved the experimental, test-selected bookmark slice with no P02 blocker; the quality pass (table-name type alias and sync-wakeup dedup in `Projection.ts`) is included. Evidence: typecheck pass, 19 focused tests, 42 files / 231 unit tests, 5 related files / 22 tests, 13 cold Chromium tests (2 P02 + 11 P01), first-attempt full dev E2E 47 passed / 1 production-only skip / 0 failed, identity-lock alone 1 pass (5.9s), production offline 1 pass with the probe absent from `.output`, build/lint pass (323 advisory warnings, none from the new source modules), inherited `README.md`-only `format:check` failure unwaived, and `git diff --check` clean. Report §7.17; durable evidence `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/p02-final-2026-12-06/`. The production memory UI remains unchanged; P03a completion is recorded below, and P03b–P03c remain unchecked.
- [x] Validate the database namespace/boundary; preserve server/account/resource isolation, existing journal identities, and store names. — Projection DB is `platform.resolveAddress("projection").database` (account-scoped in `ReplicaRuntime`), separate from the authoritative journal DB. Bookmark rows reuse `BookmarkRow.schema` keyed by `characterId`; progress is namespaced by the bound resource `storeId` (no separate namespace option). This is valid for the existing one-bookmark-resource-per-account replica; it does not claim arbitrary multi-resource/shared-schema per-row namespacing (P03c unifies the account schema first). No journal name/identity change. Account-isolation, distinct-DB, and offline-read tests pass.
- [x] Define typed tables from existing Model schema metadata wherever possible; make indexes/compound keys explicit without turning Model into an ORM. — `IndexedDbTable.make` with `BookmarkRow.schema` and keyPath `characterId`; shared `ProgressTable` keyed `["namespace","entryId"]` with only the used `byNamespace` index. Version/migrations create stores and indexes explicitly.
- [x] Implement scoped database Layers and only necessary schema/version/metadata tables. Do not pre-create speculative tables for every domain or wrap native APIs merely to rename them. — One bookmark table plus one progress table. Each open attempt builds into an owned child scope; failure closes its connections (native DB included) and success is retained until the replica scope closes. No raw API wrappers.
- [x] Implement a reusable memory/persistent projection service seam compatible with current handlers and Definition/BrowserReplica composition; storage is primarily a Layer choice. — `makeProjection(domain, options)` owns startup, journal scan, hint coalescing, exact-ID progress, one row+progress transaction, post-commit invalidation, committed and health-transition signals, background-defect observability, and retry. Storage is the `indexedDb`/`journal` Layer choice; bookmarks supply only table/version/`prepare`/`write`/`read`.
- [x] Build the smallest bookmark slice through the existing mutation/query/atom APIs, using existing native EventRow handlers/conflict semantics on durably committed entries. — Experimental layer keeps `ReadBookmarks`/`WriteBookmark`/`ReplicaAtom` identities; live write is `journalOnlyHandler(BookmarkRow)`, materialization runs `EventRow.handler` over durable entries with `conflictsFor` full-snapshot conflicts. Typed inference, the actual `ReplicaAtom` failure path, and fail→ready recovery with no new entry are tested.
- [x] Prove durability discovery for both local writes and remote imports plus startup recovery. Handler completion or in-memory applied tracking alone is not durability proof. — Local: same-tab decorated hint after `writeMany`; remote: decorated hint after `writeFromRemote` (raw memory journal posts nothing; explicit hint required) in fake and Chromium probes. Startup/reopen reads durable journal + progress; reopen applies zero handlers while rows remain. Awaited `afterWrite` reconcile preserves read-your-write. A hint in the first-subscribe gap may be missed; local writes do not depend on it and P04 owns missed-hint recovery.
- [x] Atomically commit affected projection tables and selected materialization progress. Read/decode/prepare outside the transaction where necessary; no network, sleep, or unsafe asynchronous work inside. — One `withTransaction` over `[progress, bookmark]`; `prepare` decodes and resolves conflicts before the transaction; `write` issues only schema-backed IDB request chains, including native patch read+upsert and remove. Fake and Chromium tests inject a failure after the first upsert and assert rows+progress rollback, then recovery.
- [x] Measure local editing and durable completion latency on the simplest correct path. Preserve observable failures after journal success without falsely reporting rollback or encouraging duplicate mutation retries. — Chromium probe records journal commit, hint-driven materialization, native patch/remove, awaited direct reconcile, query read, and startup timings plus journal-read/applied counters. A separate Chromium probe asserts mid-transaction rollback (`failed`, rows/progress empty) and recovery. Journal/projection failure surfaces as an observable query defect; mutation success is not converted to rollback. P09-scale benchmarking not claimed.
- [x] Keep this slice experimental until recovery/concurrency gates pass; do not globally replace handler paths. — No production wiring, no cross-tab/compaction/reset/fencing claims. Exact applied IDs are provisional and grow with retained history; P03a owns generation/CAS and compaction; P03b owns reset and cross-tab fencing; P03c owns the shared account schema. `MaterializedBookmarks` is an implementation service by convention, not type-enforced privacy; a formal query-only seam is P04.

P03 is split into three dependent implementation PR checkpoints. Each is exactly one PR and owns one review surface: the durable protocol/recovery (P03a), cross-tab/reset fencing (P03b), and the shared account schema/lifecycle (P03c). The split reflects independent review surfaces, not product-scope growth. Dependencies: P02 → P03a → P03b → P03c → P04; no domain becomes a production default before all three pass. P04–P09 keep their original IDs and ordering.

### P03a — Durable progress, crash recovery, and conflict/compaction equivalence

P03a is implemented on `persistent/p03a-durable-progress` (based on P02 `9e9f0e7`) as an experimental persistent adapter; `BookmarksReplica`, `ReplicaRuntime.bookmarks`, `useBookmarks`, and the production UI remain on the in-memory projection. The seam keeps an exact ledger (`event`/`primaryKey` diagnostics only) plus one meta identity row (`binding`, `generation`, `schemaVersion`, row count/digest) in the same transaction as rows; samples P before J under `journal.withLock(storeId)`, rereads full identity and aborts/retries under CAS, and treats every `L \ J` on a readable ledger as explicit authority loss with no local-pruning/compaction classifier (reset closed until P03b). Meta, ledger, and row integrity are read independently: a malformed ledger or meta fails closed and is preserved; a malformed row set rebuilds only when the readable ledger has no recorded ID missing from the retained journal (not a history-integrity proof). Supported history is native `EventRow` drop-only compaction over fresh retained history and incoming/server backlog; simulated physical local shrink blocks. L mapping: fresh retained and incoming native compaction pass; simulated physical shrink is unsupported and blocked. Evidence: `src/replication/Projection.ts`, `src/bookmarks/BookmarkProjection.ts` (v1→v2 native migration), `test/projection-protocol.test.ts` (29 fake-IndexedDB tests, independent production memory `BookmarksReplica` cold oracle), `test/bookmark-projection.test.ts` (19 carried P02 tests), and five new Chromium cases. Verification: typecheck/build/lint pass, focused 48 tests, 43 files / 260 unit tests, related Chromium 18/18 and bookmark Chromium 7/7 on the final tree, full dev E2E 52 passed / 1 production-only skip / 0 failed, production offline 1 pass with the probe absent from `.output`, inherited `README.md`-only format failure unwaived, `git diff --check` clean. Earlier cold runs recorded the known Vite optimizer first-import race and `identity-lock` sign-in timeout; on the final first attempt the full E2E passed 52/1/0 with identity-lock passing, and the migration probe now stages the v1 cache, reloads, then upgrades. Guard regressions 12/12 and the independent oracle/CAS 8/8 also pass. Independent review approved the corrected/quality tree; P03a closes as a bounded checkpoint, not as all L scenarios or all deliverable work. P03b and P03c are not started. Report §7.18; evidence `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/p03a-final-2026-12-06/`.

- [x] P03a checkpoint complete (bounded) — independent review approved the corrected/quality tree with no P03a blocker. First-attempt evidence: typecheck/build/lint exit 0; focused 48 (19 + 29); 43 files / 260 unit tests; related Chromium 18/18 and bookmark Chromium 7/7; full dev E2E 52 passed / 1 production-only skip / 0 failed with identity-lock passing first attempt; production offline 1 pass with probes absent from `.output`; guard regressions 12/12 and independent oracle/CAS 8/8; 376 advisory warnings with none from new source; inherited `README.md`-only format failure unwaived; `git diff --check` clean. L acceptance is **partial**: supported fresh retained and incoming native drop-only compaction pass, while physical retained-history shrink is unsupported, blocks as authority loss, and is not implemented; stale compacted retained history is not silently adopted. Ledger/meta corruption fails closed as `authorityUnknown`/`identityUnreadable` and is preserved, not auto-repaired; explicit repair is deferred to P03b/P03c. Integrity is a heuristic over readable derived state, not a history-integrity proof; a raw same-ID IndexedDB payload rewrite is outside the immutable-entry/unique-ID contract and is not detected. Report §7.18; durable evidence `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/p03a-final-2026-12-06/`. Production remains on the in-memory UI; P03b–P03c remain unchecked and unstarted.
- [x] Select and justify materialization progress and identity. Distinguish logical EventId order, physical append/insertion, remote sequence/checkpoint, materialization progress, and projection schema version. Provisional old entry IDs are acceptable for this experiment, but never treat max EventId as a missing-event cursor. Sample projection progress snapshot P before journal snapshot J and use the same `journal.withLock(storeId)` around scan+apply; after the scan, recheck the full identity/generation and commit rows+ledger under CAS in one projection transaction. Derive metadata/store namespace from one binding. No arbitrary async work or nested transactions inside the projection transaction. — Exact `(namespace, entryId)` ledger with `event`/`primaryKey` diagnostics plus one meta row (`binding`, generation, schema version, row aggregate); P-before-J under `journal.withLock(storeId)`, full-identity recheck, and CAS retry are exercised by `test/projection-protocol.test.ts` and the Chromium probes. Report §7.18.
- [x] Recover interruption after journal commit but before projection commit, projection/progress transaction failure, and failed journal persistence. Journal read errors must fail the materializer, never become empty/missing state. Missing/corrupt derived projection state may trigger an explicit safe rebuild; `L \ J` is an authority-loss tripwire, not a silent empty rebuild, and the journal is never deleted. Clear persisted rows and truncate the ledger in the same transaction. — Crash/reload recovery, post-row rollback of rows+ledger+meta, observable journal failure, deleted-row/ledger/meta and schema-version rebuilds, and every `L \ J` block are tested. A row rebuild requires a readable ledger with no recorded ID missing from retained history, not a history-integrity proof. Corrupt ledger/meta preserve state and fail closed; explicit repair is P03b/P03c.
- [x] Preserve native EventRow parity with current cold replay: older-late events needing newer conflicts; set/patch/remove; missing-row patches; duplicate and no-op entries. No custom LWW. — Protocol tests compare late older set/patch/remove, missing-row, duplicate, and no-op behavior against the independent production memory `BookmarksReplica` cold oracle; native same-ID/changed-payload dedup and idempotence pass.
- [x] Prove retained-history compaction equivalence for explicit supported event tags; document and guard unsupported combinations. Do not replace Yjs/CRDT state. — Bounded result: fresh retained and incoming/server native drop-only compaction pass against the independent oracle. Physical retained-history shrink is unsupported, blocks as `authorityLoss`, preserves rows/ledger/meta, and is not implemented. L acceptance remains partial; P03a does not claim all L scenarios or all deliverable work.
- [x] Guarantee generation non-reuse and a binding token. Keep a reset hook safely closed initially; P03b owns reset/discard fencing. — Meta persists binding/generation/schema version; generation is regenerated on rebuild and not reused by normal applies; `reset` fails closed (`ProjectionResetClosed`); binding persistence, non-reuse, and mismatch are tested.
- [x] Count journal entries read and handlers applied, including full scans; no bounded-startup claim without bounded reads. — Status reports `journalEntries`, `journalScans`, and cumulative `appliedEntries`; every reconcile performs a full journal read and row aggregate scan. No bounded-startup, performance, or pruning claim.
- [x] Tests: fake IndexedDB plus single-page Chromium recovery, rollback, and native-conflict parity. — 29 new protocol tests plus 19 carried bookmark tests pass; Chromium adds journal→reload recovery, deleted-row/ledger rebuilds, corrupt-ledger fail-closed through a second connection, and a real v1→v2 migration; related Chromium 18/18.
- [x] One PR. Depends on P02. Acceptance contributions: E, F, G, H, L. Scenario A remains partial until production. Stop and report if a guarantee requires a private cursor, journal fork, or non-atomic materialization. — Published as a draft PR based on P02. E/F/G/H contributed; L is partial as stated above; A remains partial until production. No private cursor, journal fork, or non-atomic materialization was required.

### P03b — Cross-tab coordination, reset and rejection fencing

- [ ] Coordinate tabs under the existing journal WebLock for scan+apply, with lock order journal lock → projection transaction. Revalidate progress/generation inside the lock; use CAS on contention.
- [ ] Prove stale overwrite, lost ledger update, concurrent rebuild, tab termination/interruption, and lock ordering with two real browser pages.
- [ ] Document that the browser replica already requires Web Locks through `withIdentityLock`; no additional no-WebLocks compatibility fallback is claimed.
- [ ] Preserve the baseline reset policy: reset requires all journal owners closed, and deletion may block or fail explicitly. Do not force-close live tabs, rename the journal, or fork it. Write durable resetPending/binding fencing before deletion; queries must not serve reset-invalid rows; resume after crash until the journal and remote checkpoint are clean, then clear the marker. Affected rows and ledger entries are scoped to the resource.
- [ ] Keep locally authoritative server-rejected pending entries projected per current main policy. Do not invent repair or rollback. If the actual journal repairs/replaces history, invalidate/rebuild the affected projection.
- [ ] Do not absorb unrelated preexisting in-memory/DEV reset bugs. Fix only the required persistent path; if a baseline bug blocks it, discuss the necessary scope explicitly.
- [ ] One PR. Depends on P03a. Acceptance: D, J; M partial (full account-schema verification is P03c). Stop and report if scope requires forced live-tab close, journal rename/fork, or an unguaranteed no-locks fallback.

### P03c — Shared account schema and lifecycle containment

- [ ] Introduce one unified account schema with per-resource tables and row+ledger namespacing before other verticals. Migrate the P02 bookmark projection or safely derived-rebuild it through a native version migration. A test-only second resource proves the seam; do not add speculative preferences/character tables.
- [ ] Use the public `db.database` MutableRef / query-builder `use` for normal scoped versionchange close with an explicit ReloadRequired/blocked policy. Native rebuild/delete is not ordinary data rebuild; use transactional resource clear/rematerialize.
- [ ] Preserve account-switch isolation and journal pending/checkpoint state. Quota, unavailable IndexedDB, eviction, private-mode, and corrupt/decode failures fail closed with diagnostics; unsupported browser probes are reported untested, not presented as real private/quota evidence.
- [ ] Prove schema blocked/versionchange, logical rebuild, and account isolation in multi-page browsers.
- [ ] One PR. Depends on P03b. Acceptance: K, M, and J schema rebuild. Stop and report if it needs an Effect patch/private API, DB-version name fallback, or journal deletion as a cache reset.

Projection and journal databases are initially separate unless research proves otherwise. No cross-database atomicity claim. Do not introduce physical journal pruning.

### P04 — Cross-tab Reactivity and Query/ReplicaAtom integration

- [ ] Reuse existing notifications with distinct JournalChanged and ProjectionChanged responsibilities. Journal hints wake catch-up, uploads/pending inspection, materialization, and Yjs; projection hints wake database queries/atoms/directories.
- [ ] Publish only after successful projection transaction completion; rollback emits no committed-change notification. Batch when appropriate.
- [ ] Ensure query subscriptions and invalidations share the query builder's actual Reactivity registry. Do not provide an unrelated registry.
- [ ] Define application/database/account/schema/resource/model key namespaces and explicit table/collection/entity relationships. Test whether collection and entity keys overlap; invalidate both explicitly when required by native matching.
- [ ] Receiving a remote hint invalidates locally without rebroadcast loops. Messages contain keys/identifiers, not sensitive rows, events, or credentials.
- [ ] Recover missed hints from durable state on activation, account initialization, existing focus/visibility/pageshow triggers, reconnect, or explicit refresh as appropriate. Do not add a periodic poll unless existing lifecycle mechanisms are insufficient.
- [ ] Compare ordinary query invalidation, optional native reactive streams, and explicit keys; choose the smallest meaningful improvement. Keep IndexedDbQueryBuilder available inside implementations, not exposed to UI.
- [ ] Preserve Query schemas, payload/result inference, ordinary handlers, scoped subscriptions, race-free initial emissions, observable errors, stable atom identities, and equivalent-result suppression. Atoms must not become a second durable cache.
- [ ] Verify no-op updates do not visibly reload/remount/reset UI; measure which entity and collection queries rerun.
- [ ] Use real-browser multi-page tests for transaction timing, remote imports, concurrent materialization, dropped hints, lifecycle upgrades, account switching, and disposal.

### P05 — Complete bookmarks as the first production vertical

- [ ] Adopt the generic table/Layer/materialization/query path without bookmark-specific replay, checkpoints, locks, recovery, listeners, or registries.
- [ ] Preserve Model, native events, Mutation, Query, authorization, journals, UI contracts, and sync semantics.
- [ ] Verify immediate local edits, journal durability, current persistent projection, offline cross-tab updates, reload, rebuild, concurrent tabs, remote device changes, and authorization.
- [ ] Run correctness scenarios before enabling production adoption; update README/report with an actual working example and measurements.

### P06 — Character projections and inactive directory queries

Depends on successful bookmarks, not on preference migration.

- [ ] Persist character scalars, outfits, and journal-backed initialization/removal with resource-namespaced keys and appropriate indexes. Migrate other actual structured character models only after inventory.
- [ ] Preserve existing character/outfit query/mutation contracts, native conflicts, compaction, and outfit membership checks.
- [ ] Keep journal-backed provenance distinct from server-directory bootstrap display cache. Preserve current offline bootstrap behavior without manufacturing replicated history or overwriting newer journal/removal state.
- [ ] Query previously materialized inactive summaries without opening/replaying each journal, constructing every EventLog, activating remote sessions, or creating Y.Docs.
- [ ] Persist the directory structured snapshot/overlay cache as required by the confirmed migration scope. Preserve actual completeness, pending/awaiting-canonical state, request ordering, decode behavior, and account scoping; derived display/loading/error state stays ephemeral.
- [ ] Preserve locally remembered data versus current authorized membership, pending local overlays, active resources, and public projections. Neither cached rows nor filtered responses establish authorization; follow current authoritative snapshot/revocation policy.
- [ ] Investigate listing/filtering/sorting/index lookup/bookmark membership/local resource discovery. Maintain pending-scalar status without disguising per-journal scans as indexed reads; document practical nonrelational limitations.
- [ ] Measure directory simplification and inactive-read costs. Retain required membership/overlay machinery rather than removing it merely because rows persist.

### P07 — Preferences migration with explicit cost evaluation

Mandatory by the user's scope amendment; may proceed after bookmarks independently of character work.

- [ ] Compare current reconstruction with persistent singleton/assignment storage: startup latency, cross-tab behavior, database initialization overhead, public-route bundle and initialization impact.
- [ ] Choose the cheapest correct persistent arrangement and lazy Layer ownership; do not eagerly initialize a large account database on public routes without evidence.
- [ ] Persist explicit assignments, not frozen defaults. Reads compose current defaults; remove restores current defaults; empty history, version/default changes, account isolation, pending/rejected behavior, compaction, reload, and cross-tab semantics remain correct.
- [ ] Report tradeoffs even if persistence is slower. A serious unexplained regression requires a documented plan adjustment, not an unsupported performance claim.

### P08 — Replay simplification and Yjs regression

- [ ] Distinguish persistent structured materializers, memory projections, Yjs documents, remote bookkeeping, recovery, and diagnostics as separate replay consumers.
- [ ] Reuse native event reading/conflict lookup without forcing identical lifecycles on all consumers.
- [ ] Remove only proven redundant per-tab structured replay/applied tracking, SubscriptionRefs, directory readers, caches, and invalidation machinery. Keep memory adapters and intrinsic EventLog/Yjs catch-up.
- [ ] Preserve incremental Yjs updates, CRDT metadata, origins, feedback-loop prevention, durable/offline editing, cross-tab catch-up, remote sync, and scoped disposal. Shared structured rows do not synchronize Y.Docs.
- [ ] Run existing synchronization/Yjs tests and browser regressions. Document snapshot/merged-update opportunities without building a new CRDT snapshot architecture.
- [ ] Record genuinely eliminated mechanisms separately from complexity moved into generic materialization.

### P09 — Performance, compatibility, documentation, final assessment

- [ ] Benchmark the recorded baseline and final head using representative synthetic and application workloads at 100, 1,000, 10,000, and 100,000 entries if practical.
- [ ] Measure replica initialization, first/additional-tab startup, local observation and durable completion, cross-tab propagation, journal entries read/applied, incremental materialization, projection decoding, indexed queries, directory loading, memory/storage growth, query reruns, and bundle changes.
- [ ] Separate journal I/O, handler work, decoding, query execution, and UI rendering; include environments, methodology, repetitions/limitations, and relevant counters.
- [ ] Test the production build in already-supported browsers; record Web Locks, IndexedDB, BroadcastChannel, upgrade/deploy, quota, and private-mode limitations. Do not imply support from Chromium alone or introduce a worker/OPFS requirement.
- [ ] Run final typecheck, unit/integration tests, lint, build, affected/full E2E as supported, format checks, and diff checks. Attribute baseline failures precisely; check changed Markdown without reformatting unrelated user work.
- [ ] Complete README and report; revalidate every A–R scenario on the final head. Record Pass, Partial pass, Fail, or Not tested with methods and limitations; no relabeling unsupported scenarios as success.

## 6. Acceptance matrix — original A–R meanings

All scenarios are **Not tested** in this planning revision. Baseline checks do not close them. These IDs must not be repurposed as general architecture requirements.

| ID  | Scenario and required evidence                                                                                                                                      | Main checkpoints          |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------- |
| A   | Persistent initialization after bookmark reload; measure journal reads and materialization, not just returned rows.                                                 | P02, P05, P09             |
| B   | Offline same-context cross-tab mutation: immediate local update, automatic peer update, durable state, no remote request needed.                                    | P04, P05                  |
| C   | Separate-device remote change synchronizes and appears in both original tabs.                                                                                       | P04, P05                  |
| D   | Concurrent tabs discover the same missing work without lost changes, harmful duplicate application, stale overwrite, or incorrect progress.                         | P03b, P04                 |
| E   | Older logically ordered EventRow event arriving later matches existing native in-memory conflict resolution.                                                        | P03a, P05                 |
| F   | Crash after durable journal commit but before materialization recovers after restart.                                                                               | P03a                      |
| G   | Projection/progress transaction failure leaves no partial multi-table commit; retry recovers.                                                                       | P03a                      |
| H   | Failed journal commit does not leave permanent projection state absent from durable history.                                                                        | P03a                      |
| I   | Suppressed BroadcastChannel hints recover through durable-state/lifecycle inspection.                                                                               | P04                       |
| J   | Delete/invalidate derived projection only; rebuild matches prior result from the journal.                                                                           | P03b, P03c, P05           |
| K   | Projection schema upgrade safely migrates/rebuilds while preserving journal and pending work.                                                                       | P01, P03c, P04            |
| L   | Compacted retained history reconstructs fresh/stale projections correctly; unsupported combinations are explicit.                                                   | P03a, P05, P06, P07       |
| M   | Account switching/multiple tabs isolate rows, queries, messages, pending-work policy, and subscription disposal.                                                    | P03b, P03c, P04, P06, P07 |
| N   | Inactive character summary query avoids unnecessary journals, replay, remote activation, EventLogs, and Y.Docs.                                                     | P06                       |
| O   | No-op invalidation causes no unnecessary remount/reset/visible reload or equivalent-result UI update.                                                               | P04                       |
| P   | Entity/collection invalidation correctness and actual query reruns are measured without range tracking.                                                             | P04, P09                  |
| Q   | Existing collaborative text, sync, and cross-tab Yjs regression tests pass.                                                                                         | P06, P08, P09             |
| R   | Production build works in supported browser environments without SQLite WASM, OPFS, SharedWorker, or mandatory topology; remaining compatibility limits documented. | P09                       |

## 7. Correctness and ownership gates

- Journal durability precedes persistent materialization. A local handler invocation is not a committed event.
- Projection changes and progress commit together; invalidations follow actual successful completion. Verify what native “completion” guarantees about browser durability.
- Native EventRow conflicts determine outcomes, not arrival order or a custom LWW implementation.
- Short cross-tab coordination protects resource state/progress, including rebuild/reset races. Account/schema fencing prevents older contexts from writing incompatible state.
- Missed notifications recover from durable state; no notification is authority.
- Rejection/recovery follows the inspected current policy, including history repair/replacement. Persistent state cannot keep exposing discarded/rejected history after recovery.
- Account switch disposes old subscriptions and isolates storage; it does not automatically delete prior-account history or pending work unless current policy requires that.
- Every connection, transaction, listener, queue, subscription, and materializer has explicit scoped ownership and interruption behavior.
- Storage/materialization/query failures are observable. Do not silently call stale data current, widen public errors gratuitously, or treat a durable-but-not-yet-materialized mutation as safely undone.
- An unsupported correctness-critical combination must be guarded or block rollout; documenting it alone is not permission to corrupt state.

## 8. Deliverables and documentation

Deliver the reusable native persistent adapter, scoped browser Reactivity integration, durable materialization/recovery/concurrency/schema handling, complete bookmarks migration, mandatory structured-domain migrations confirmed above, inactive character/directory improvements, README examples, and `PERSISTENT_MATERIALIZATION_REPORT.md`.

README examples must cover choosing memory versus IndexedDB Layers, deriving typed tables and explicit indexes, ordinary/reactive Query implementations through ReplicaAtom, adding a new persistent model, cross-tab configuration, and recovery/rebuild. Domain examples must not contain generic replay/checkpoint/listener code or speculative native signatures.

The report must contain:

1. **Existing architecture:** verified source revision, current durability/replay/reactivity, seven inventory distinctions, and concrete complexity.
2. **Effect IndexedDB investigation:** exact versions/source references, required modules, indexed query capabilities, transaction guarantees, reactivity registry/keys, lifecycle/cross-tab gaps, unstable APIs, and workarounds.
3. **Implemented architecture:** journal authority, typed projections, lifecycle/progress, coordination, browser Reactivity, Query/Atom integration, account isolation/recovery, and final filesystem structure.
4. **Correctness guarantees:** durable/materialized/UI milestones, commit boundaries, interruption, older-late conflicts, compaction, rejection repair/reset/replacement.
5. **Before and after:** a table covering projection persistence, cold initialization, full replay, applied tracking, cross-tab materialization, query invalidation, SubscriptionRefs, inactive reads, directory overlays, query complexity, and new-vertical cost. Distinguish elimination from relocation.
6. **Performance:** actual baseline/final measurements and methodological limits; full scans remain full scans even when fewer handlers run.
7. **Acceptance results:** original A–R, each Pass/Partial pass/Fail/Not tested, evidence, and limitations.
8. **Alternatives:** existing memory projections, native Effect IndexedDB, Dexie, SQLite, and shared-transaction journal integration; compare Levels A/B/C. Hypothetical alternatives are not implemented or benchmarked.
9. **Upstream opportunities:** verify missing append cursors/bounded reads, post-commit subscriptions, nondestructive pending inspection, shared transactions, and cross-tab observation; propose smallest useful changes without publishing.
10. **Remaining limitations:** journal scanning/checkpoints, cross-database atomicity, compaction, schema changes, coordination/browser/deploy support, API stability, materialization/progress storage growth, quota/eviction, and unresolved recovery issues.
11. **Final assessment:** explicitly answer all twelve questions below.

### Final assessment questions

1. Can native IndexedDB supply most relevant Dexie benefits?
2. Does IndexedDbQueryBuilder simplify projections?
3. Is Effect Reactivity sufficient for cross-tab invalidation?
4. Is materialization correct under crashes and concurrent tabs?
5. Does startup require less replay work, distinguishing reads from applies?
6. Are inactive reads more efficient?
7. Is the directory simpler?
8. Were unnecessary SubscriptionRefs/replay responsibilities eliminated?
9. Did the public API remain simple?
10. Is custom infrastructure small enough to maintain?
11. Which remaining problems genuinely require upstream APIs?
12. Should persistence become the default, remain an optional adapter, or be reconsidered?

## 9. Verification and rollout decision

Use the scripts available at the selected revision, expected to include `pnpm typecheck`, `NODE_OPTIONS=--expose-gc pnpm test`, `pnpm lint`, `pnpm build`, `pnpm format:check`, and `pnpm test:e2e`, with focused browser specs during implementation and `git diff --check`. Reconfirm commands and browser support rather than inheriting historical setup claims.

Real browsers are required for transaction lifetime/durability timing, commit-relative invalidation, cross-tab concurrency, dropped hints, upgrade/versionchange, and production compatibility. Fake IndexedDB and memory journals complement rather than replace them.

No rollout recommendation if journal/projection authority diverges, native conflicts change, reset/rejection/account isolation regresses, durable work is lost, or stale tabs can overwrite current state. Significant unexplained latency/startup/bundle regressions require investigation and an explicit decision. Failures, partial results, unsupported cases, and untested environments must remain visible in the report; no blanket waiver converts them to passing acceptance.

The planning task ended with an updated plan. P01 implementation and its authorized draft-PR publication are recorded in the status line and report §7.16; P02+ remains separate and unstarted.
