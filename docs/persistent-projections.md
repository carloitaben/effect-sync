# Persistent projections: architecture, evidence, and acceptance

Status: final documentation for checkpoint E, 2026-12-08, after an independent final delta and acceptance signoff. Branch `persistent/bounded-replay`, worktree `/Users/carloitaben/Desktop/effect-sync-bounded-projections`, committed and published as one final draft child of PR27 in stack #25. E1 (replay selection), E2 (measurement), and this E3 document are accepted under the agreed scope; checkpoint E is checked. The A–D checkpoints remain draft PRs 23, 24, 26, and 27, and nothing here is merged. This is not a claim of user line-by-line review, automatic merge, or production readiness; the measurement limits and known costs below remain.

This document is the portable contract and evidence reference for the stack. It records behavior verified from the current production sources, the E1 quality evidence, and the E2 measurement report. It does not add a runtime guarantee, latency budget, service-level objective, migration, compatibility promise, or new user acceptance. It replaces no external measurement artifact; it carries the numbers needed to audit the claims from inside the repository.

## 1. Authority and layers

The durable EventLog journal is the sole authority for replicated state. Every browser projection is derived, local, and rebuildable. No projection row is replication authority, and no cached row or directory overlay authorizes access. The server keeps the canonical event log and its own SQL authorization/projection data; browser derived storage is never shipped to the server.

```mermaid
flowchart TD
  UI["React atoms and editor"] -->|"query / mutation"| BR["BrowserReplica<br/>one bound store"]
  BR --> EL["Effect EventLog<br/>native handlers + validation"]
  EL --> J[("IndexedDB journal<br/>per account or character")]
  EL --> SYNC["Sync client"]
  SYNC --> SERVER["Sync server<br/>authorization + SQLite"]
  BR --> LOCALS["Replica locals<br/>ProjectionRuntime"]
  LOCALS --> MAT["ProjectionMaterializer<br/>prepare + revision CAS"]
  J -->|"full journal read"| MAT
  MAT --> DB[("account-projection<br/>derived rows + progress + meta")]
  MAT -->|"post-commit change"| UI
  DB -->|"apply-first read"| UI
```

- **Journal durability:** a completed local mutation commits the native journal before any projection work. A projection failure never rolls the journal back, never deletes entries, and never retries the mutation as a duplicate write.
- **Derived durability:** the browser account projection is a second IndexedDB database. It survives reloads but is disposable by design: rebuilding re-derives rows from the journal. Pending uploads, remote checkpoints, offline markers, and identity live in the journal or key-value storage, not in the derived database. The trusted character bootstrap seed is per-tab state composed from the directory cache (a derived store, not journal authority); deleting that derived database loses the seed until a directory refresh.
- **Live documents:** character text is a Yjs `Y.Doc` reconstructed from durable `CharacterDocumentUpdated.v1` events. The document itself is per-tab ephemeral memory, not a persisted projection row. Yjs compaction shapes replay delivery; it does not make the document a database.
- **Authentication:** Better Auth identifies the user; server-side SQL authorization decides access. Projection caches, directory snapshots, and local overlays never grant a role or membership.

## 2. Account projection owner and schema

[`src/replication/AccountProjection.ts`](../src/replication/AccountProjection.ts) constructs one lazy owner per account runtime. Construction and Layer building open nothing; the first persistent read, write-materialization, or rebuild opens one connection for all concurrent users. The observable session is `Uninitialized | Opening | Open | ReloadRequired | Failed | Released`.

- Acquisition is single-flight. A first acquisition writes `Opening`, forks the open in the owner scope, and shares one deferred. Cancelling one waiter leaves the open alive; cancelling every waiter does not poison a later caller.
- `use` revalidates the session after user work, so a native `versionchange` cannot return a stale success. `VersionChange`, `VersionTooNew`, and `Blocked` become visible `ReloadRequired` states; an ordinary open failure is terminal and visible. Release is terminal, settles waiters, and closes a late native success instead of reviving the owner.
- Identity/owner startup requires the Web Locks path in the browser ([`BrowserPlatform.ts`](../src/sync/BrowserPlatform.ts)); without `navigator.locks` it fails explicitly with `IdentityLockUnavailable`. The per-instance semaphore fallback is not cross-tab coordination. Do not claim the browser demo works without Web Locks while account identity startup requires them.
- [`src/replication/AccountProjectionSchema.ts`](../src/replication/AccountProjectionSchema.ts) defines one native schema at version 1 and creates every store in the initial migration. A fresh local demo has no users, so there is no upgrade callback, migration chain, importer, marker, or old-format fallback.

| Store                 | Shape                                     | Purpose                                                       |
| --------------------- | ----------------------------------------- | ------------------------------------------------------------- |
| `bookmark-resource`   | `[namespace, characterId]`, `byNamespace` | Derived bookmark rows                                         |
| `character-resource`  | `[namespace, rowKey]`, `byNamespace`      | Character presence plus outfit rows per character journal     |
| `preference-resource` | `[namespace, setting]`, `byNamespace`     | Explicit preference assignments only; defaults are never rows |
| `directory-cache`     | singleton key `directory`                 | Last accepted snapshot, overlays, counter, snapshot ticket    |
| `projection-meta`     | key `namespace`                           | Derived content schema version and durable revision           |
| `projection-progress` | `[namespace, entryId]`, `byNamespace`     | Durable applied journal entry IDs                             |

The physical account database is named `account-projection` and scoped by the existing address resolver, yielding an `account:["<server>","<user>"]:account-projection` database. It is deliberately distinct from the older unmerged P05/P06 `projection` database, which this stack never opens, migrates, or deletes. A physical database name is never used as a native EventLog store ID.

Rows are namespaced by the bound resource's `storeId` string. `makeProjectionMaterializer` checks the binding before use: an account journal must parse to the account user ID, and a character journal must parse to that character ID. A mismatch fails with `ProjectionBindingError` instead of writing a row under the wrong namespace.

## 3. Apply, read, and rebuild protocol

[`src/replication/ProjectionMaterializer.ts`](../src/replication/ProjectionMaterializer.ts) implements one resource's derived view over the native journal. [`src/replication/ProjectionRuntime.ts`](../src/replication/ProjectionRuntime.ts) supplies lazy per-replica acquisition, apply-first reads, post-commit refresh, and a coarse change stream.

Apply proceeds in this order:

1. Take `journal.withLock(storeId)`. When Web Locks exist this is the cross-tab section; otherwise the journal's own per-instance semaphore applies, which is why the revision CAS below is the real fence.
2. In one read-only transaction, read the resource's `projection-meta` and full `projection-progress` set. If meta is absent, also read orphan rows so a lost meta row cannot silently adopt the wrong rows.
3. Read and sort the full durable journal, filter to the domain's relevant events, and compute entries missing from durable progress. Validate the derived content schema version and fail `ProjectionRepairRequired` if progress names an entry no longer in the journal.
4. Prepare all row changes outside IndexedDB: decode payloads, run the native `EventRow` handler (set/patch/remove), resolve conflicts against the full journal, and read affected current rows. A patch never creates a row; a missing row stays a no-op.
5. Open one read-write transaction over the resource rows, progress, and meta. Re-read meta, recheck the content schema for an ordinary apply, and require the meta revision to equal the snapshot revision. Abort and retry if it moved. Write the prepared rows, insert one progress row per applied entry, and write `revision + 1`.
6. Publish a committed change only after the transaction commits, and only for a real apply or rebuild. A no-op with nothing missing publishes nothing.

A stale prepared apply or rebuild loses the revision CAS and retries from a fresh snapshot, up to four attempts. Persistent contention becomes a visible `ProjectionError`, not an overwrite. Rebuild uses the same single transaction: it clears only this resource namespace's rows and progress, re-derives them from the journal, and writes a revision above both the durable and already-observed revision. It does not touch another resource's namespace or meta row.

Reads always reconcile first: `runtime.all` applies missing entries and then reads persisted rows. `Mutation.ClientLifecycle.afterWrite` runs only after the native journal commit; a failed projection refresh is caught, logged, and published as a change so mounted queries re-run and the storage failure surfaces as a visible read/Atom error. It never rolls back the committed journal entry and never retries the mutation. The persistent character post-write path reads `runtime.persisted` (no second apply) to compose presence and record the pending directory row; ordinary bookmark and preference reads use `runtime.all` and reconcile.

This protocol is deliberately not a cursor or a wall-clock cache:

- every apply reads and sorts the full durable journal;
- every entry resolves conflicts by scanning the full journal, so a cold apply or rebuild is quadratic in the number of relevant entries in the worst case;
- the applied progress set grows one durable row per applied entry, so the control read grows with the journal;
- reads still have to reconcile before they can serve the derived rows.

## 4. Replay selection

[`src/replication/JournalReplay.ts`](../src/replication/JournalReplay.ts) and [`src/replication/Replica.ts`](../src/replication/Replica.ts) expose one typed choice per replica: `{ _tag: "All" }` or `{ _tag: "Only", tags }`, with `replayAll`, `replayNothing`, and `replayOnly(tags)` helpers. `BrowserReplica.layer` takes the same optional field next to `handlers`, `locals`, and `changes`; a replica answers the question once and keeps it for its lifetime. Model, Mutation, Query, Definition, EventRow, `ReplicaAtom`, and the public store identities are unchanged.

| Replica                               | Selection                              | Meaning                                                                                      |
| ------------------------------------- | -------------------------------------- | -------------------------------------------------------------------------------------------- |
| Generic `BrowserReplica.layer` client | `All` (default)                        | Replays every declared journal entry into its in-memory handlers                             |
| Persistent bookmarks                  | `Only []`                              | No volatile replay; rows come from the durable account projection                            |
| Persistent preferences                | `Only []`                              | No volatile replay; assignments come from the durable account projection                     |
| Persistent character                  | `Only ["CharacterDocumentUpdated.v1"]` | Replays document updates into the live Y.Doc; character/outfit rows come from the projection |
| All explicit `layerMemory` adapters   | `All`                                  | The in-memory handlers are the row store and the independent oracle                          |

Semantics inside `makeJournalReplay`:

- every requested `Only` tag is validated against the native log's declared events before storage, identity, journal, or platform access; an unknown tag fails with `ReplicaReplaySelectionError`;
- selection is applied before the missing-entry check, conflict computation, cold compaction, and marking; unselected entries never enter the applied set;
- selected entries keep journal-ID ordering, native cold compaction, conflict resolution, and the existing live-handler serialization;
- after a successful cold replay, only the selected original raw entry IDs are marked. A compactor's synthetic merged entry is never marked, and a failed cold replay marks nothing;
- live local and remote entries mark only when the selection replays their tag;
- a replica that replays nothing keeps no replay hint consumer, wake queue, tracker, or forked replay worker (the projection runtime keeps its own invalidation hint stream). It still performs one raw journal read at open for the factual diagnostic count, and `SyncStatus` keeps its existing full-journal poll.

The startup ordering matters. For any selection that replays something, the wake queue and one consumer per hint stream are created and started synchronously before the first `journal.entries` read. A durable append plus its hint during hydration therefore cannot be lost because no listener existed yet. The two permanent regressions are in [`test/browser-replica.test.ts`](../test/browser-replica.test.ts) (undeclared tag rejected before storage/platform access) and [`test/journal-replay.test.ts`](../test/journal-replay.test.ts) (a real BroadcastChannel hint during the initial read is replayed without a second wake). A first draft of this ordering dropped the hint; the preserved failure log is `first-failure-preordering-fix.log` in the external E1 evidence directory. The pre-fix source bytes were not archived, only their sha256, so do not claim the final harness was green on its first attempt or that the old revision can be byte-verified from the artifact.

Replay selection changes only this local hydration path. Remote ingest still runs through the native `EventLog` registry handlers inside the journal, with the existing native validation, authorization, compaction, and descriptor checks. `SyncStatus` pending polls, the native server, the server-side handlers, and the Yjs bridge are unchanged. Counts from the actual kernel with the registered compactors (1000 distinct row keys × 3 raw sets, plus 3 document updates for the hybrid case):

| Policy / journal                                       | Raw entries | Replay callbacks | Raw IDs marked | Structured-row IDs marked |
| ------------------------------------------------------ | ----------- | ---------------- | -------------- | ------------------------- |
| Before, journal-only rows                              | 3000        | 1000             | 3000           | 3000                      |
| After, persistent bookmarks or preferences (`Only []`) | 3000        | 0                | 0              | 0                         |
| Before, hybrid character                               | 3003        | 1001             | 3003           | 3000                      |
| After, persistent character (`Only [doc]`)             | 3003        | 1                | 3              | 0                         |
| After, memory adapters (`All`)                         | 3003        | 1001             | 3003           | 3000                      |

The old bytes produced 1000 row callbacks because bookmark, preference, and character rows all register native `EventRow` compaction; 3000 callbacks appears only when no compactor is registered. The 1000-row × 3-set probe is the compaction-backed baseline, so the reduction is 1000 callbacks / 3000 tracked IDs to 0 / 0 for pure-persistent replicas, not 3000 callbacks to 0.

## 5. Verticals

### Bookmarks

[`BookmarksReplica.ts`](../src/bookmarks/BookmarksReplica.ts) binds the account owner and builds the persistent runtime; [`BookmarkHandlers.ts`](../src/bookmarks/BookmarkHandlers.ts) keeps the native write handler journal-only and reads through the projection runtime; [`BookmarkMaterializer.ts`](../src/bookmarks/BookmarkMaterializer.ts) adapts the unchanged `BookmarkRow.v1` set/patch/remove semantics to `bookmark-resource` rows. A bookmark is one row keyed by target character ID under the account namespace. Bookmark authorization is ownership of the bookmark store, not access to the target character.

### Characters and outfits

[`CharacterMaterializer.ts`](../src/character/CharacterMaterializer.ts) derives one presence row plus native-keyed outfit rows per character namespace in `character-resource`. [`CharacterProjection.ts`](../src/character/CharacterProjection.ts) keeps presence as `base | patched | removed`: a set establishes a base, a patch never creates a base or resurrects a removal, and a later set in journal order is the only resurrection path. The persistent character read composes journal presence with the trusted directory seed; a journal base wins, a removal is final, and pre-base patches only dress the seed.

Only `WriteCharacter` and `WriteOutfit` await post-commit materialization. A text-only document update does not scan the structured journal on write. Document updates are replayed into the live Y.Doc. In the E1 compacted probe, cold replay keeps document compaction and marks the three raw document IDs while never marking the synthetic merged ID. The Y.Doc, bridge diagnostics, and seed belong to the character replica scope; a projection rebuild leaves all of them in place.

### Preferences

[`PreferenceMaterializer.ts`](../src/preferences/PreferenceMaterializer.ts) stores only explicit `UserPreferenceAssignment.v1` rows in `preference-resource`. The three defaults are never materialized: [`preferenceValuesOf`](../src/preferences/PreferenceProjection.ts) merges the current defaults over the persisted assignments on every read, so a later default change is not frozen into a row and an explicit assignment equal to today's default still persists. Native EventRow semantics are preserved: patch never creates, remove deletes, and a patch ordered after a remove does not resurrect. [`PreferencesServer.ts`](../src/preferences/PreferencesServer.ts) stays set-only and journal-only; the read query still returns the full boolean record.

### Directory cache

[`src/directory/Cache.ts`](../src/directory/Cache.ts) stores one typed singleton: the last accepted server snapshot, tagged overlays (`pending | awaitingCanonical | settled`), a monotonic counter, and the last applied snapshot ticket. Every write runs in one read-write transaction that re-reads the durable model, so two tabs or a late snapshot cannot overwrite a peer's pending row with a stale copy. `beginSnapshot` and `commitSnapshot` order responses; an older response is ignored.

Membership and roles come only from an accepted complete snapshot. Overlays cover only IDs already in that snapshot and never add a member. A complete snapshot that omits a character is a revocation, not an unknown row; a filtered query is not membership evidence. Inactive rows are read from the table only. The directory path opens no character journal and activates no character replica; the active-character binding performs the one pending-scalar check and records the projected presence. A directory-only route mounts no character replica.

Refresh runs on open, manual refresh, reconnect, visible resume, and every 30 seconds while visible and online. Peer hints reload only the cache table. After a rare crash, inactive badges show the last-known snapshot/overlay until the character is opened or its rows are rebuilt. A `CacheInvalid` decode failure is a blocking error with manual derived-database reset guidance even offline. There is no automatic network repair, cache delete, or memory fallback.

## 6. Cross-tab, offline, and resume

Cross-tab propagation reuses the existing channels:

- journal writes post a payload-free hint on `effect-eventlog-hints:<database>` after the durable commit;
- receivers reread the durable journal and apply missed entries serialized against the live handlers; a redundant hint is harmless, and a lost hint is corrected by any later hint or read because reads reconcile;
- resume signals are the existing `window` focus, `pageshow`, and visible `visibilitychange` events;
- directory peer hints reload the typed cache table only.

There is no new worker, channel, multiplexer, keyed observer, or owner state machine. A suspended tab rechecks durable state on resume. A hint during initial replay is handled by the consumer ordering in section 4.

A structured local mutation commits the journal, awaits projection materialization, and returns without waiting for the network. A document-only mutation commits the journal and updates the live Y.Doc without scanning the structured journal. The normal UI therefore reads its own write immediately. Explicit **Go offline** is a per-tab session-storage flag that pauses sync for that character; it never pauses browser networking, and it survives reloads of that tab. Pending uploads remain journal state and are counted through the existing remote checkpoint. A rare storage failure is an explicit reload/rebuild state; it is not a false rollback, not a duplicate write, and not proof that a healthy journal commit failed.

## 7. Failure and recovery contract

| Condition                                                                            | Behavior                                                | Recovery                                                              |
| ------------------------------------------------------------------------------------ | ------------------------------------------------------- | --------------------------------------------------------------------- |
| `VersionChange`                                                                      | Visible reload-required state; connection closed        | Reload                                                                |
| `VersionTooNew`                                                                      | Visible reload-required state; no downgrade or delete   | Update the app, then reload                                           |
| `Blocked`                                                                            | Visible reload-required state; late open is closed      | Close competing tabs, then reload                                     |
| `Released` / `Failed`                                                                | Terminal session for this tab                           | Reload                                                                |
| `ProjectionRepairRequired` (`schema-version`, `progress-unknown`, `materialization`) | Read fails; nothing is repaired silently                | Rebuild only that resource from the durable journal                   |
| Plain read/storage fault                                                             | Read fails; rows are not claimed stale                  | Reload, or explicitly rebuild that resource                           |
| Rebuild failure                                                                      | Visible rebuild error                                   | Retry reload/rebuild                                                  |
| Directory `CacheInvalid`                                                             | Blocking error with manual reset guidance, even offline | Reload; delete only the derived `account-projection` database; reload |
| `IdentityLockUnavailable`                                                            | Identity startup fails explicitly                       | Use a browser with Web Locks                                          |

A resource rebuild is available through the bookmarks panel, the character recovery/debug UI, and the settings panel. It re-derives only that resource namespace and its progress, preserving:

- every journal entry and journal ID; pending uploads, remote checkpoints, offline markers, and identity stay in their existing storage;
- sibling resource rows, progress, and meta rows in the same account database;
- the live Yjs document, bridge state, and trusted bootstrap seed;
- account/projection schema version 1 and its six stores.

There is no destructive journal-discard path in this checkpoint: no scheduled-discard helper, startup discard hook, or discard address key exists, and nothing deletes a journal or IndexedDB database at runtime. The only developer reset is deleting the local `account-projection` database; never delete `character-journal:*` databases or pending uploads.

## 8. Measurements and their limits

E2 measured the production bookmark projection in real Chromium IndexedDB through the native journal factory, `makeAccountProjection` and the version 1 schema, `makeBookmarkProjection`, and `makeProjectionRuntime`. Fixture seeding and inspection were outside every timed span. The measured environment was Chromium 159.0.8154.6 headless under Playwright 1.65.1, macOS 14.6 arm64 on an Apple M1 Pro with 16 GB, Node 26.12.1, Vite 8.3.8 dev server, a single worker, and a fresh ephemeral profile. Repository versions resolve to Effect 4.1.5, Playwright 1.65.1, and Vite 8.3.8. The probe ran on an isolated origin with uniquely named probe databases and deleted them afterwards.

Medians in milliseconds, with observed min–max in parentheses. Cold and rebuild used 3 samples; warm and append used 5 samples. N is the number of distinct raw durable journal entries, each with a fixed 53-byte encoded `BookmarkRow.v1` payload.

| Operation                           | N=10          | N=100            | N=1000              |
| ----------------------------------- | ------------- | ---------------- | ------------------- |
| cold owner open                     | 1.1 (1.1–1.3) | 1.3 (1.1–5.9)*   | 1.4 (1.3–1.7)       |
| cold initial apply                  | 2.9 (2.6–4.4) | 16.8 (16.4–17.8) | 172.1 (169.7–178.2) |
| cold first read                     | 0.6 (0.6–0.6) | 2.6 (2.4–2.7)    | 20.1 (19.9–20.6)    |
| warm no-missing apply               | 1.4 (1.2–1.4) | 9.7 (9.4–9.7)    | 92.1 (91.5–92.8)    |
| warm persisted read                 | 0.6 (0.5–0.6) | 2.4 (2.3–2.6)    | 20.3 (19.9–20.6)    |
| runtime apply-first read            | 1.8 (1.8–1.9) | 12.2 (11.4–12.6) | 111.7 (105.7–121.7) |
| one local append: journal commit    | 0.4 (0.4–0.5) | 0.5 (0.4–0.7)    | 0.6 (0.6–0.8)       |
| one local append: post-commit apply | 2.0 (1.8–2.3) | 10.4 (9.9–20.0)  | 93.6 (92.4–106.0)   |
| one local append: read              | 0.6 (0.6–0.6) | 2.4 (2.3–2.5)    | 20.3 (19.9–20.6)    |
| explicit rebuild                    | 7.3 (7.0–7.9) | 38.3 (37.2–39.4) | 384.2 (377.1–403.4) |

\*The 5.9 ms first sample at N=100 is first-use schema creation in that fresh database; later opens were about 1.1–1.3 ms. An independent clean run agreed within a few percent, for example cold apply 2.9 / 16.0 / 173.7 ms and rebuild 7.2 / 38.4 / 372.6 ms. Outliers are reported, not hidden. No confidence interval or latency budget is claimed.

Read/scan attribution at N=1000 (harness wrappers around the journal and IndexedDB, not a production counter API):

| Operation                             | Journal reads | Journal rows scanned | Row reads                   | Rows written                            |
| ------------------------------------- | ------------- | -------------------- | --------------------------- | --------------------------------------- |
| warm no-missing apply                 | 1             | 1000                 | 1001 (meta + 1000 progress) | 0                                       |
| warm persisted read                   | 0             | 0                    | 1001 (meta + 1000 rows)     | 0                                       |
| runtime apply-first read              | 1             | 1000                 | 2002 (both spans)           | 0                                       |
| one appended entry: post-commit apply | 1             | 1001                 | 1002                        | 3 (row, progress, meta)                 |
| explicit rebuild                      | 1             | 1006                 | 1007                        | 2013 (1006 rows, 1006 progress, 1 meta) |

The key distinction is that a warm apply scans and sorts the whole journal but materializes zero bookmark rows, while a persisted read reads zero journal entries but hydrates every persisted row. The runtime read is both spans in sequence. The rebuild dataset ended at N+6 journal entries after 5 appended local entries and 1 remote import; progress is one durable row per applied entry, not a fixed count. At N=1000 that meant 1006 rows and 1006 progress rows.

Rebuild preservation was repeated three times per size. Each rebuild reported success, applied every journal entry, and left the journal ID digest identical before and after, the pending upload count and ID digest unchanged, meta namespace `bookmarks:<account>` at schema version 1 with revision advancing 6 → 7 → 8 → 9, and a sibling bookmark resource namespace unchanged. Progress IDs exactly matched the journal ID set. Approximate JSON sizes at N=1000 were 125,733 bytes of bookmark rows (~126 KB) and 98,588 bytes of progress (~99 KB); those are `JSON.stringify` sizes, not IndexedDB or disk bytes.

Directory singleton load at 10 and 100 cached characters measured 0.1 ms and 0.2 ms medians and opened zero per-character journal databases. The integrated inactive-query proof remains the inherited C native 4/4 evidence; E2 measured only the singleton read and the zero-journal-open fact, not a full inactive query benchmark.

Source cost against these trees, recomputed from the live worktree with tests, e2e, docs, and config excluded:

- against D `d843fe9`: 6 files, +145 / −26 (net +119);
- against `main faf7cd4`: 39 files, +4629 / −780 (net +3849).

The older bookmark-only figure of about +3853 net lines is prior evidence for a different contract; it is not a speed or quality comparison with this stack.

The measurements support only bounded, single-machine statements: the production bookmark projection can apply and read 10/100/1000 raw durable entries at these costs, a warm apply is dominated by the full journal scan/sort, a persisted read avoids journal I/O, an append costs one row/progress/meta commit then a full re-apply, rebuild is the most expensive path, and rebuild does not touch journal IDs, pending uploads, siblings, or meta namespace. They do not support route latency, app startup, UI responsiveness, end-to-end sync latency, or a before/after improvement over `main`. They exclude the app UI, authentication, network, remote replication, Yjs replay, the SyncStatus poll, the BroadcastChannel hint wrapper, private mode, eviction, power loss, Firefox, and WebKit. There is no 100k-entry stress test, disk-byte accounting, or production-bundle comparison.

Read this plainly: at 1000 entries the measured runtime read is about 112 ms, and the remaining cost is the reconciliation scan, not an instant cache.

## 9. Acceptance matrix

Statuses mean: **Confirmed** for the covered test/evidence surface; **Limited** for a confirmed behavior whose scale or browser surface is narrower than the claim; **Unverified** where no reliable evidence exists. Nothing in this table is a new guarantee.

| Area                               | Objective                                                                                                                            | Evidence                                                                                                                                                                                                                                                                                                        | Status                                                                                                                                |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| Bookmarks                          | Durable derived rows; journal-first write; apply-first read; resource-only rebuild                                                   | [`bookmark-materializer.test.ts`](../test/bookmark-materializer.test.ts), [`bookmarks-projection-integration.test.ts`](../test/bookmarks-projection-integration.test.ts), [`bookmarks-server.test.ts`](../test/bookmarks-server.test.ts), [`bookmarks-persistent.spec.ts`](../e2e/bookmarks-persistent.spec.ts) | Confirmed                                                                                                                             |
| Characters and outfits             | Presence/outfit rows from the journal; document-only replay; bootstrap composition; reload persistence                               | [`character-materializer.test.ts`](../test/character-materializer.test.ts), [`character-cold-replay.test.ts`](../test/character-cold-replay.test.ts), [`character-persistent.spec.ts`](../e2e/character-persistent.spec.ts), [`character-patch-only.spec.ts`](../e2e/character-patch-only.spec.ts)              | Confirmed                                                                                                                             |
| Preferences                        | Only explicit assignments persist; defaults merge at read; native patch/remove semantics; server stays set-only                      | [`preference-materializer.test.ts`](../test/preference-materializer.test.ts), [`preferences-replica.test.ts`](../test/preferences-replica.test.ts), [`preferences-layer-memory.test.ts`](../test/preferences-layer-memory.test.ts), [`preferences-persistent.spec.ts`](../e2e/preferences-persistent.spec.ts)   | Confirmed                                                                                                                             |
| Directory inactive path            | Table-only query/filter/sort/refresh; zero character journal opens; snapshot-only membership                                         | [`directory-cache.test.ts`](../test/directory-cache.test.ts), [`directory-runtime.test.ts`](../test/directory-runtime.test.ts), [`directory-client.test.ts`](../test/directory-client.test.ts), [`directory-persistent.spec.ts`](../e2e/directory-persistent.spec.ts)                                           | Limited: confirmed 10/100 + native E2E, not large scale                                                                               |
| Authorization isolation            | Cached rows never grant; account and character namespaces isolated; revoked rows hidden; sign-out/session behavior                   | [`authorization.test.ts`](../test/authorization.test.ts), [`auth.test.ts`](../test/auth.test.ts), [`auth.spec.ts`](../e2e/auth.spec.ts), account-isolation E2E cases                                                                                                                                            | Confirmed                                                                                                                             |
| Offline acknowledgment and pending | Local commit acknowledged before network; pending uploads survive reload and rebuild                                                 | [`bookmarks-projection-integration.test.ts`](../test/bookmarks-projection-integration.test.ts), [`pending-upload.spec.ts`](../e2e/pending-upload.spec.ts), rebuild preservation in section 8                                                                                                                    | Confirmed for the covered flows                                                                                                       |
| Read after write                   | A normal local write commits the journal and materializes before the command returns; reads serve that state without network waiting | [`bookmarks-projection-integration.test.ts`](../test/bookmarks-projection-integration.test.ts) (“writes journal-first, and materializes rows”), read-your-write E2E cases                                                                                                                                       | Confirmed                                                                                                                             |
| Cross-tab, resume, lost hint       | Durable hints trigger rereads; resume events trigger rereads; a missed hint recovers on a later hint or read                         | [`journal-replay.test.ts`](../test/journal-replay.test.ts), [`account-runtime.test.ts`](../test/account-runtime.test.ts), [`bookmarks-persistent.spec.ts`](../e2e/bookmarks-persistent.spec.ts), [`preferences-persistent.spec.ts`](../e2e/preferences-persistent.spec.ts)                                      | Confirmed; hints are coarse, not live-state sharing                                                                                   |
| Owner lifecycle                    | Lazy open; single-flight; cancel isolation; terminal release; versionchange; version-too-new; blocked; storage failure               | [`account-projection.test.ts`](../test/account-projection.test.ts), [`bookmarks-persistent.spec.ts`](../e2e/bookmarks-persistent.spec.ts) versionchange/rebuild-guidance cases                                                                                                                                  | Limited: owner-unit + integrated versionchange; fresh-open TooNew/Blocked UI unverified                                               |
| Revision CAS                       | A stale apply or rebuild loses to a newer commit and retries                                                                         | [`bookmark-materializer-concurrency.test.ts`](../test/bookmark-materializer-concurrency.test.ts), [`character-materializer.test.ts`](../test/character-materializer.test.ts) stale-apply/stale-rebuild cases                                                                                                    | Confirmed                                                                                                                             |
| Document origin and compaction     | Only document updates replay; cold compaction keeps raw document IDs and never marks the synthetic merge; failure marks no source    | [`journal-replay.test.ts`](../test/journal-replay.test.ts), [`character-cold-replay.test.ts`](../test/character-cold-replay.test.ts), E1 count probe                                                                                                                                                            | Confirmed                                                                                                                             |
| Public model API                   | Model/Mutation/Query/Definition/EventRow/ReplicaAtom identities and composition unchanged; no new optimistic engine                  | Current sources and their existing tests; E1 diff changes only replay selection and vertical wiring                                                                                                                                                                                                             | Confirmed by source and test compilation                                                                                              |
| Memory adapter                     | Explicit `layerMemory` remains usable without IndexedDB and acts as an independent cold oracle                                       | [`bookmarks-projection-integration.test.ts`](../test/bookmarks-projection-integration.test.ts), [`preferences-layer-memory.test.ts`](../test/preferences-layer-memory.test.ts), character memory tests                                                                                                          | Confirmed; character memory shares the presence reducer with the persistent path, so it is not an independent presence implementation |
| Fresh schema, no legacy            | One native version 1 with six stores; no migration chain, importer, marker, or fallback                                              | [`account-projection.test.ts`](../test/account-projection.test.ts) schema test, [`schema-store-id.test.ts`](../test/schema-store-id.test.ts), E2 store inspection                                                                                                                                               | Confirmed                                                                                                                             |

### Known limits and unverified surfaces

- **Full-journal costs remain.** Each apply rereads/sorts the full journal and reads the full progress set; a doc-only character rereads/sorts the full journal per hint; cold apply/rebuild resolves conflicts per entry against the full journal (quadratic worst case); the directory singleton rewrites/reads a whole `O(N)` model per transaction; `SyncStatus` still polls the journal every second. No cap, journal cursor, or new scan index was added.
- **Measurement scope.** One Chromium version on one machine, single worker, external Vite dev server, ephemeral profile, isolated probe origin, bookmark vertical only for timings. No 100k entries, disk-byte accounting, production bundle comparison, app UI/auth/network/Yjs/poll/hint-wrapper timing, or before/after claim.
- **Browser matrix.** Chromium only. Fresh-open `VersionTooNew` and `Blocked` are owner-unit and external native-direct only, not reached by the actual app UI (the integrated E2E reaches `versionchange`). Private mode, storage eviction, physical power loss, Firefox, and WebKit are unverified. An old derived database is cleared only manually.
- **Parallel execution.** The recorded Playwright result is 58 passed plus 1 production-only skip in a single-worker development run, and 1 passed for the production offline shell. That is not an all-parallel suite claim. The known parallel `auth:151` and identity-lock flakes remain known and unproven.
- **Provenance.** A pre-fix replay-ordering failure log and the old file's sha256 were preserved, but the pre-fix bytes were not archived, so the old revision cannot be byte-verified from the artifact. An earlier candidate run was not green on its first attempt; do not claim a first-attempt green run for the replay-ordering work.
- **Publication.** No CI and no automatic merge. This document, E1, and E2 are published as one final draft child of PR27 in stack #25 after the final signoff; the A–D checkpoints remain draft PRs 23, 24, 26, and 27. Nothing is merged, and no production-readiness claim is made. The PR URL, stack, and verification are recorded in the external closure at `/Users/carloitaben/Desktop/effect-sync-persistent-recovery/bounded-e-published-2026-12-08/SUMMARY.md` rather than a follow-up commit here.

## 10. Verification pointers

Run from the repository root:

```sh
pnpm typecheck
NODE_OPTIONS=--expose-gc pnpm test
pnpm lint
pnpm format:check
pnpm build
pnpm exec playwright install chromium
pnpm test:e2e
E2E_PROD=1 APP_PORT=3300 pnpm test:e2e offline-shell
git diff --check
```

The recorded E1 quality pass reported 284 unit tests across 47 files, typecheck exit 0, build success, lint warnings only in pre-existing classes, touched-file formatting clean, and `git diff --check` clean. Playwright at the identical production bytes reported 58 passed plus 1 production-only skip for the full development matrix and 1 passed for the production offline shell, with a single worker. E2 is external measurement harness code, not a repository script; its exact commands, JSON/CSV, logs, hashes, and raw ranges live in the external E2 directory named below, while this document carries the portable numbers and the repository test pointers a reviewer needs.

External evidence directories used for these claims (provenance, not required to read the repository behavior above):

- `/Users/carloitaben/Desktop/bounded-e1-replay-2026-12-08/` — E1 candidate evidence, counts, E2E logs, source hashes;
- `/Users/carloitaben/Desktop/bounded-e1-quality-2026-12-08/` — E1 quality/finalization evidence and pre-fix log;
- `/Users/carloitaben/Desktop/bounded-e1-review-2026-12-08/` — independent E1 review and probes;
- `/Users/carloitaben/Desktop/bounded-e2-measurements-2026-12-08/` — E2 harness, runs, JSON/CSV, commands, hashes.
