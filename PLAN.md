# Bounded persistent projections (replacement stack)

Status:
- Branch `persistent/bounded-bookmarks`, worktree `/Users/carloitaben/Desktop/effect-sync-bounded-projections`, baseline `main = origin/main = faf7cd4`.
- A1–A9 candidate; independent correctness approved; whole-vertical quality completed (`/Users/carloitaben/Desktop/bounded-a-vertical-quality-2026-12-06/EVIDENCE.md`); focused post-quality correctness signoff approved (`/Users/carloitaben/Desktop/bounded-a-final-review-2026-12-06/DELTA-SIGNOFF.md`, all 28 hashes match). A10 user complexity review accepted 2026-12-07. Checkpoint A is complete and accepted for a small-scale project.
- Production default is the persistent account projection; `layerMemory` stays explicit; no new hint channel.
- Publication status: approved to commit and publish this checkpoint A as a new draft PR against `main`; the old draft PRs (15/16/18/19/20/21/22) stay open and unchanged. The PR URL, when known, is recorded in the external closure at `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/bounded-a-published-2026-12-07/SUMMARY.md` rather than a follow-up commit here.
- Nothing is merged. Later checkpoints B–E are unchecked and unauthorized until a new lead brief; old work is preserved and untouched.

## 1. Product contract

- The durable EventLog journal is the sole authority. Projections are derived, local, and rebuildable; no projection state may become replication authority.
- Acknowledged offline edits and pending uploads are never lost. Rebuilding derived rows must not delete journal entries, remote checkpoints, offline/discard markers, pending state, or bootstrap data.
- Account/resource isolation and existing authorization decide what can be read or written. Cached rows never authorize.
- A completed local mutation commits the journal first, then awaits projection materialization. It never waits for the network. A subsequent read returns the correct normal state or a visible storage failure.
- Normal cross-tab committed updates refresh in other tabs. Suspended tabs recheck durable state on resume (`focus`/`pageshow`/`visibility`).
- Rare storage failure is an explicit blocking error with reload guidance. A local projection rebuild is allowed. No silent automatic reload, automatic memory fallback, network requirement, or journal deletion may paper over it.
- Rebuild is not journal discard. Discarding journal history remains an explicit user action fenced against concurrent writes; no such bookmark or character discard path is built in this checkpoint.
- Preserve the existing Model/Mutation/Query/Definition/BrowserReplica/ReplicaAtom model, native EventRow conflicts, Yjs behavior, journal identities, store IDs, and authorization. Pin native Effect IndexedDB at the main version (`effect`/`@effect/platform-browser` 4.1.5). No Dexie, ORM, SQL/range engine, mandatory worker, or second optimistic system.
- A native-memory projection remains an explicit optional adapter and an independent cold-replay oracle, never an environment-selected fallback.

## 2. Bounded architecture

One lazy account-scoped projection database per account runtime, opening only when the persistent bookmark vertical is used. Rows are namespaced by the bound resource `storeId`; control state is account- and resource-keyed. Additive native versions only.

Minimal control state:

- `projection-meta` per resource: content schema version, durable `revision`, and a small reset fence (`resetEpoch`/`resetPending`) reserved for a future destructive discard. No digest, generation registry, or diagnostic ledger.
- `projection-progress` per resource: the needed durable applied EventJournal entry IDs. The set is retained because remote imports may be retroactive/unordered; materialization still reads the full journal and resolves conflicts with full-journal `conflictsFor`.
- Resource row tables: only bookmark rows in the first vertical.

Apply protocol:

1. Take `journal.withLock(storeId)`. This is cross-tab only when Web Locks exist; the journal's per-instance semaphore fallback is not cross-tab coordination and therefore requires the stale-batch CAS below.
2. Read the durable revision and applied IDs, read the journal, order entries natively, and compute the missing set with full-journal conflicts.
3. Prepare asynchronously outside IndexedDB: decode payloads, resolve set/patch/remove, read affected rows. No network, sleeps, or arbitrary async work in a transaction; no nested transactions.
4. Open one IndexedDB transaction over resource rows, applied IDs, and meta. Re-read the fence revision and abort/retry if it moved. Atomically write the prepared rows, progress, and `revision + 1`.
5. Publish a coarse committed change only after the transaction commits; existing journal post-commit hints and resume signals trigger durable reconciliation. Journal commits may already hint before projection, but receivers apply under lock against the actual durable journal, so no projection-specific ping is added. Rollback/block/no-op materialization publishes nothing.

Recovery and races:

- Startup/reopen reads durable rows, applied IDs, and the `revision`; a `revision` already projected is not re-applied.
- A stale prepared batch loses the revision CAS; it never overwrites a newer rebuild or apply, and a reset-epoch bump is also fenced.
- Rebuild derives only the affected resource's rows and applied set from the journal, bumps `revision`, and preserves other resources, meta for other resources, bootstrap state, pending work, markers, and the journal. Its single atomic, revision/epoch-fenced transaction is sufficient for the current bookmark scope; no staged multi-step rebuild protocol is needed.
- No destructive reset is implemented. The control record reserves a `resetPending`/`resetEpoch` gate so reads, apply, and rebuild fail explicitly (`ProjectionResetPending`) if an intent is ever observed, but no production path sets that intent and no journal reset protocol exists. If a destructive discard is introduced later it must: write intent before clearing anything, gate reads/writes while pending, clear only the resource namespace and its applied progress, rebuild from the journal, and complete atomically under the revision/epoch fence — resuming or blocking explicitly on a crash, never inferring completion from absence. Deleting journal history stays a separate explicit, write-fenced user action outside this checkpoint.
- Coarse invalidation carries only store ID/account identity, no rows, events, credentials, or sensitive keys. It reuses the existing `effect-eventlog-hints:` channel, `platform.recoveryHints`, and the materializer's committed stream; there is no new hint type. Receivers recheck durable revision, ordinary queries rerun their existing `changes` path, and no keyed observer is required. A read always reconciles first, so a lost or redundant hint is safe.
- An open that encounters a newer database version becomes visible `ReloadRequired`/blocked state. It must not delete the account database, silently downgrade, or switch to memory.
- The account owner must prove lazy open, single-flight acquisition, scoped cleanup, and cancel isolation. The existing RcRef/prototype owner (all-cancel poisoning; fix paused at ~503 lines) is evidence of risk, not a component to adopt. A minimal explicit closed/unhealthy/blocked contract is preferred, but its tests must prove release and interruption before the vertical is accepted.

## 3. Checkpoint A — smallest useful vertical (complete, accepted)

Persistent bookmarks, coarse cross-tab refresh, lazy account/resource ownership, and explicit failure/local rebuild. No character, directory, or preference migration in this checkpoint.

- [x] A1. Establish the implementable baseline on this worktree: re-read the main bookmark/replica/journal paths, confirm 4.1.5 native IndexedDB behavior against approved dependency source, and record the exact commands. No dependency upgrade; add `fake-indexeddb` only if the tests need it.
- [x] A2. Add the lazy account projection owner and session states: uninitialized, opening, open, reload-required/blocked, failed. Single-flight; versionchange closes the connection; version-too-new is a visible reload block; release finishes waiters and rejects late success/error without resurrection or all-cancel poisoning.
- [x] A3. Add the additive bookmark account schema: resource-namespaced bookmark rows, per-resource progress, per-resource meta with the reserved reset fence. Keep existing bookmark Model/EventRow/store identities and `ReadBookmarks`/`WriteBookmark` contracts.
- [x] A4. Revision fence and apply/recovery protocol implemented per section 2. Only the applied-ID set needed by reprocessing; no digests, generation registry, full identity CAS, or diagnostic ledger. Stale prepared apply and stale rebuild lose the revision/epoch CAS, and an already-projected revision is not re-applied.
- [x] A5. Live handlers are journal-only and materialize post-commit: the native EventRow handler validates and resolves set/patch/remove without writing rows, the real `ClientLifecycle.afterWrite` awaits reconcile after the journal commit, and reads apply-first. A projection failure is visible on the next read, never reported as a rolled-back journal commit, and never retried as a duplicate mutation.
- [x] A6. Explicit local rebuild only, reached from the panel: clears only the affected resource's rows and applied progress, writes the next `revision` in one atomic fenced transaction, and gates reads/apply/rebuild while a reserved reset intent is pending. No journal deletion and no new bookmark discard or reset path; the reset gate is a fence, not a built protocol.
- [x] A7. Coarse cross-tab and suspended-tab recovery wired: post-commit hints carry store/account identity only; receivers re-run apply, which rechecks the durable revision; existing focus/pageshow/visibility recovery signals and session changes refresh ordinary queries with unchanged Query/Atom identities. A redundant hint is safe, and a lost hint is corrected on the next read.
- [x] A8. `layerMemory` stays an explicit adapter with independent cold replay as the oracle; production default at the real root is the persistent projection; there is no automatic memory fallback.
- [x] A9. Verification and gate:
  - fake IndexedDB `pnpm test`: 227 passed across 43 files. Covers lazy single-flight/release/cancel isolation, blocked/version-change/version-too-new, schema namespacing, stale apply vs a peer commit, stale rebuild vs a reset-completion revision/epoch bump, no-op/reopen progress, pending-reset gating without journal touch, cold-replay parity for late older set/patch/remove/empty/missing-row entries, rebuild preserving journal IDs and pending uploads, and rows/progress/meta namespaced per resource.
  - native Chromium `APP_PORT=3237 playwright test e2e/bookmarks-persistent.spec.ts --workers=1`: 8 passed. Covers same-context offline two-tab committed refresh, read-your-write, reload persistence, separate-context peer import, account isolation, hint-suppressed resume via focus→pageshow→visibility, redundant-hint rerun of the native `getAll`, schema-corruption rebuild with journal IDs and `entrySequence` byte-identical, versionchange reload guidance, and the storage-guidance fix with reload plus rebuild.
  - native full suite (earlier independent baseline, before the UI-guidance and quality passes): `APP_PORT=3237 playwright test` 41 passed, 1 skipped (offline-shell, prod-only); `E2E_PROD=1 APP_PORT=3237 playwright test e2e/offline-shell.spec.ts` 1 passed.
  - checks: `pnpm typecheck`, `pnpm build`, `pnpm lint` (0 warnings in new production modules), changed-file `oxfmt --check`, and `git diff --check` clean; `pnpm format:check` fails only on untouched `README.md`; the repo has no CI.
  - independent review: correctness/integration APPROVED with no correctness or contract blocker (`/Users/carloitaben/Desktop/bounded-a-final-review-2026-12-06/NOTES.md`); its one guidance mismatch was fixed UI-only and re-verified (`/Users/carloitaben/Desktop/bounded-a-guidance-fix-2026-12-06/EVIDENCE.md`). Whole-vertical quality is complete and the focused post-quality correctness signoff is APPROVED (`/Users/carloitaben/Desktop/bounded-a-final-review-2026-12-06/DELTA-SIGNOFF.md`: 28/28 hashes match, no confirmed regression or blocker, typecheck exit 0); A10 user review accepted 2026-12-07, so checkpoint A is complete.
  - quality pass (`/Users/carloitaben/Desktop/bounded-a-vertical-quality-2026-12-06/EVIDENCE.md`): 5 non-UI files, +9/−41 (net −32), dead-surface removal only with intended behavior unchanged; focused 60 tests, full 227, `pnpm typecheck`/`pnpm build`/`pnpm lint`, touched-file `oxfmt --check`, and `git diff --check` all pass; native `e2e/bookmarks-persistent.spec.ts` 8/8 pass after the pass. Full dev E2E 41 passed/1 skipped and production offline 1 remain the earlier independent baseline; neither later pass reran them.
  - native gaps, not blockers: true fresh-open `VersionTooNew` and `Blocked` are owner-unit and external native-direct tested, not reached by actual-UI E2E (the integrated E2E reaches `versionchange` only), and the panel maps `VersionTooNew` to the same reload guidance. The `ProjectionResetPending` panel branch is unreachable while no reset path exists. Private-mode/eviction, physical power loss, Firefox, and WebKit guarantees are unverified; optional transparent recovery may follow but does not block this checkpoint.
  - evidence records exact production size: net +1,781 src TS lines (+1,800/−19) against `main faf7cd4`, excluding tests, e2e, docs, and config. The old published P05 figure of ~3,853 is prior evidence, not recomputed here; same broad category but a different contract, so this candidate is about 54% smaller by that comparison. No new guarantees or performance claims: every read/apply still reads and sorts the full durable journal and resolves full-journal conflicts, which remains a known, accepted cost.
- [x] A10. User reviewed total complexity on 2026-12-07 and accepted this checkpoint as production-ready enough for a small-scale project. Checkpoint A is complete; B–E remain unchecked and are not authorized until a new lead brief.

Selective reuse is allowed and expected: the old `persistent/p05-persistent-bookmarks` row adapter, namespaced-table idea, bookmark domain/handlers, cold-oracle and protocol race tests, and bookmark E2E flows are references. Reuse only pieces that satisfy the contract above; do not cherry-pick the old `Projection.ts` (2453 lines) or the old full owner wholesale.

## 4. Provisional later checkpoints (all unchecked, no design now)

- [ ] B. Characters and outfits plus journal-backed initialization provenance and bootstrap display, preserving Yjs document/bridge behavior and existing wakes.
- [ ] C. Directory inactive structured cache, server-snapshot membership authority, overlays, and pending markers without opening per-character journals.
- [ ] D. Preferences migration using the cheapest justified persistent arrangement and lazy ownership.
- [ ] E. Replay simplification where proven redundant, performance measurement, documentation, and the final acceptance matrix.

Order, splitting, and adoption remain tentative; every later checkpoint is unchecked and no later design or migration is authorized or expanded here until a new lead brief. None authorizes a production default switch by itself.

## 5. Guardrails and known context

- Do not add by default: full row digests, generation/full-identity CAS, a diagnostic ledger, reference-counted owner machinery, keyed observation, a new optimistic layer, or a second event system.
- Do not add a new hint channel, keyed observer, or native journal-hint/lease plumbing; reuse `effect-eventlog-hints:`, `platform.recoveryHints`, and the coarse committed stream.
- No bookmark reset or discard protocol exists in this checkpoint; the reserved `resetPending`/`resetEpoch` gate only fails access explicitly and is not a user-facing reset. The raw character `SyncPanel` discard path is outside this checkpoint, so a future character migration must fence that discard before adopting the journal there.
- The account projection is a fresh database at native version 1 at its own address (`account-projection`), deliberately distinct from the older unmerged P05/P06 `projection` database, which this checkpoint never opens, migrates, upgrades, downgrades, or deletes.
- Native Chromium E2E covers the integrated app flow; owner-unit and external native-direct tests cover fresh-open `VersionTooNew` and `Blocked`. Private mode, storage eviction, physical power loss, Firefox, and WebKit are unverified; optional transparent recovery there is future work, not a checkpoint A blocker.
- Old published P05 context (historical, not a target): about +3853 net production TypeScript lines, including about 3490 in new primary modules; test/E2E additions were much larger. A rough ~350-line verified deletion engine was reported elsewhere, not 1300–1700. These numbers are context only; no estimate or LOC goal is baked into this plan.
- P06a and debug WIP from the old worktree are not inputs. Old refs, drafts, artifacts, and worktrees stay untouched.
- Stop only if a user product guarantee must be relaxed or a wide architecture choice is required. Routine implementation choices are recorded, not escalated.
