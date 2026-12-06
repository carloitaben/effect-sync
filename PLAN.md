# Persistent browser materialization

Status: P00 and P01 are complete. P01 was executed in an isolated worktree under explicit local authorization, recovered byte-exact after that worktree was cleaned into `/Users/carloitaben/Desktop/effect-sync-persistent-projections` on `persistent/p01-effect-probe-recovered`, and independently approved (report §7.16). The earlier publication hold is lifted only for this completed research/probe checkpoint: the lead authorizes committing it and publishing it as a draft PR based on `main`; no merge is authorized, and P02+ is not started. P00/P01 evidence is recorded below and in `PERSISTENT_MATERIALIZATION_REPORT.md` (§7.14–§7.16). The plan's substantive scope and checkpoints are unchanged.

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

- [x] P01 checkpoint complete — independent review approved the nine-file research/probe candidate with no correctness blocker. Evidence: 41 files / 212 unit tests, 18 focused unit probes, 11 focused Chromium probes (reviewer cold 2/2 full-spec 11/11; implementer 6/6 full cold and 8/8 minimal cold), full dev E2E 45 passed / 1 skipped on rerun after a known baseline `identity-lock` sign-in timeout that passed alone, production offline 1 passed, typecheck/build/lint pass, and the inherited `README.md`-only `format:check` failure remains unwaived. Report §7.14–§7.16; durable evidence under `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/`. P02 remains unchecked and unstarted.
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

- [ ] Validate the database namespace/boundary; preserve server/account/resource isolation, existing journal identities, and store names.
- [ ] Define typed tables from existing Model schema metadata wherever possible; make indexes/compound keys explicit without turning Model into an ORM.
- [ ] Implement scoped database Layers and only necessary schema/version/metadata tables. Do not pre-create speculative tables for every domain or wrap native APIs merely to rename them.
- [ ] Implement a reusable memory/persistent projection service seam compatible with current handlers and Definition/BrowserReplica composition; storage is primarily a Layer choice.
- [ ] Build the smallest bookmark slice through the existing mutation/query/atom APIs, using existing native EventRow handlers/conflict semantics on durably committed entries.
- [ ] Prove durability discovery for both local writes and remote imports plus startup recovery. Handler completion or in-memory applied tracking alone is not durability proof.
- [ ] Atomically commit affected projection tables and selected materialization progress. Read/decode/prepare outside the transaction where necessary; no network, sleep, or unsafe asynchronous work inside.
- [ ] Measure local editing and durable completion latency on the simplest correct path. Preserve observable failures after journal success without falsely reporting rollback or encouraging duplicate mutation retries.
- [ ] Keep this slice experimental until recovery/concurrency gates pass; do not globally replace handler paths.

### P03 — Materialization correctness, recovery, and coordination

- [ ] Select and justify progress bookkeeping. Distinguish logical EventId order, physical append/insertion, remote sequence/checkpoint, materialization progress, and projection schema version. Never use max EventId as a missing-event checkpoint.
- [ ] Preserve exact native EventRow conflicts, including older-late events that need newer conflicting history. Test set/patch/remove, missing-row patches, duplicate events, no-ops, and comparison with current cold replay.
- [ ] Recover interruption after journal commit but before projection commit, rollback of multi-table projection/progress failure, failed journal persistence, missing/corrupt projections, and schema migration/rebuild.
- [ ] Coordinate multiple tabs with short resource-scoped locks/transactions; read/revalidate progress inside coordination. Test duplicate non-idempotent work, stale overwrite, lost updates, concurrent rebuilds, tab termination, interruption, and lock ordering.
- [ ] Define reset/discard/replacement fencing with concurrent materialization. Deleting projection rows before deleting a journal alone is insufficient: another tab must not recreate or expose pre-reset state during that window.
- [ ] Preserve the actual current permanent-rejection policy. If it repairs, discards, or replaces history, invalidate/rebuild the corresponding projection and prevent rejected state resurfacing. If writes intentionally remain pending/local, preserve that behavior. Do not assume rejection always means “keep pending, never rollback.”
- [ ] Preserve revocation, account lifecycle, subscription disposal, pending-work policy, schema compatibility, and remote checkpoints.
- [ ] Prove compaction equivalence to retained-history cold replay for supported policies. Applied IDs can disappear or be replaced; an ever-growing exact-ID set is not a solution by itself. Document unsupported combinations and guard them rather than accepting incorrect output.
- [ ] Inspect how missing entries are actually discovered. Count full scans even if handlers apply incrementally; no bounded-startup claim without bounded reads.
- [ ] Test quota, eviction, unavailable IndexedDB, private browsing limitations, and corrupt/decode failures where practical; surface diagnostics without destroying authoritative history.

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

| ID  | Scenario and required evidence                                                                                                                                      | Main checkpoints   |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------ |
| A   | Persistent initialization after bookmark reload; measure journal reads and materialization, not just returned rows.                                                 | P02, P05, P09      |
| B   | Offline same-context cross-tab mutation: immediate local update, automatic peer update, durable state, no remote request needed.                                    | P04, P05           |
| C   | Separate-device remote change synchronizes and appears in both original tabs.                                                                                       | P04, P05           |
| D   | Concurrent tabs discover the same missing work without lost changes, harmful duplicate application, stale overwrite, or incorrect progress.                         | P03, P04           |
| E   | Older logically ordered EventRow event arriving later matches existing native in-memory conflict resolution.                                                        | P03, P05           |
| F   | Crash after durable journal commit but before materialization recovers after restart.                                                                               | P03                |
| G   | Projection/progress transaction failure leaves no partial multi-table commit; retry recovers.                                                                       | P03                |
| H   | Failed journal commit does not leave permanent projection state absent from durable history.                                                                        | P03                |
| I   | Suppressed BroadcastChannel hints recover through durable-state/lifecycle inspection.                                                                               | P04                |
| J   | Delete/invalidate derived projection only; rebuild matches prior result from the journal.                                                                           | P03, P05           |
| K   | Projection schema upgrade safely migrates/rebuilds while preserving journal and pending work.                                                                       | P01, P03, P04      |
| L   | Compacted retained history reconstructs fresh/stale projections correctly; unsupported combinations are explicit.                                                   | P03, P05, P06, P07 |
| M   | Account switching/multiple tabs isolate rows, queries, messages, pending-work policy, and subscription disposal.                                                    | P03, P04, P06, P07 |
| N   | Inactive character summary query avoids unnecessary journals, replay, remote activation, EventLogs, and Y.Docs.                                                     | P06                |
| O   | No-op invalidation causes no unnecessary remount/reset/visible reload or equivalent-result UI update.                                                               | P04                |
| P   | Entity/collection invalidation correctness and actual query reruns are measured without range tracking.                                                             | P04, P09           |
| Q   | Existing collaborative text, sync, and cross-tab Yjs regression tests pass.                                                                                         | P06, P08, P09      |
| R   | Production build works in supported browser environments without SQLite WASM, OPFS, SharedWorker, or mandatory topology; remaining compatibility limits documented. | P09                |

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
