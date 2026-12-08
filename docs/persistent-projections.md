# Persistent projections: architecture and limits

Status: current contract for the composable replication refactor, implemented in the working tree on `main`; final verification is recorded in §11. Nothing here is a migration, compatibility promise, latency budget, or new performance claim.

This document records how derived browser state is declared, written, read, rebuilt, and registered today. It also keeps the persistence semantics and known costs that did not change: the full-journal apply/read protocol, revision fencing, resource isolation, and the explicit recovery path.

## 1. Authority and layers

The durable EventLog journal is the sole authority for replicated state. Every browser projection is derived, local, and rebuildable. No projection row is replication authority, and no cached row or directory overlay authorizes access. The server keeps the canonical event log and its own SQL authorization/projection data; browser derived storage is never shipped to the server.

```mermaid
flowchart TD
  UI["React atoms and editor"] -->|"query / mutation"| BR["BrowserReplica.persistent<br/>one bound store"]
  BR --> EL["Effect EventLog<br/>native handlers + validation"]
  EL --> J[("IndexedDB journal<br/>per account or character")]
  EL --> SYNC["Sync client"]
  SYNC --> SERVER["Sync server<br/>authorization + SQLite"]
  BR --> RUNTIME["typed runtime service<br/>ProjectionRuntime"]
  RUNTIME --> MAT["ProjectionMaterializer<br/>prepare + revision CAS"]
  J -->|"full journal read"| MAT
  MAT --> DB[("account-projection<br/>AppDatabase schema<br/>rows + progress + meta")]
  MAT -->|"post-commit change"| UI
  DB -->|"apply-first read"| UI
```

- **Journal durability:** a completed local mutation commits the native journal before any projection work. A projection failure never rolls the journal back, never deletes entries, and never retries the mutation as a duplicate write.
- **Derived durability:** the browser projection is a second IndexedDB database. It survives reloads but is disposable by design: rebuilding re-derives rows from the journal. Pending uploads, remote checkpoints, offline markers, and identity live in the journal or key-value storage, not in the derived database. The trusted character bootstrap seed is per-tab state composed from the directory cache (a derived store, not journal authority); deleting that derived database loses the seed until a directory refresh.
- **Live documents:** character text is a Yjs `Y.Doc` reconstructed from durable `CharacterDocumentUpdated.v1` events. The document itself is per-tab ephemeral memory, not a persisted projection row. Yjs compaction shapes replay delivery; it does not make the document a database.
- **Authentication:** Better Auth identifies the user; server-side SQL authorization decides access. Projection caches, directory snapshots, and local overlays never grant a role or membership.

## 2. The app's local database

[`src/app/AppDatabase.ts`](../src/app/AppDatabase.ts) is the composition root for native browser storage. `AppProjectionVersion` declares one native version containing every current store, and `AppProjectionSchema` creates each object store and index explicitly in the initial migration. IndexedDB declares nothing by itself, so the schema duplicates the table and index list intentionally.

| Store                 | Shape                                     | Purpose                                                       |
| --------------------- | ----------------------------------------- | ------------------------------------------------------------- |
| `bookmark-resource`   | `[namespace, characterId]`, `byNamespace` | Derived bookmark rows                                         |
| `character-resource`  | `[namespace, rowKey]`, `byNamespace`      | Character presence plus outfit rows per character journal     |
| `preference-resource` | `[namespace, setting]`, `byNamespace`     | Explicit preference assignments only; defaults are never rows |
| `directory-cache`     | singleton key `directory`                 | Last accepted snapshot, overlays, counter, snapshot ticket    |
| `projection-meta`     | key `namespace`                           | Derived content schema version and durable revision           |
| `projection-progress` | `[namespace, entryId]`, `byNamespace`     | Durable applied journal entry IDs                             |

A resource module declares only its own table and a narrow version: [`src/bookmarks/BookmarkProjection.ts`](../src/bookmarks/BookmarkProjection.ts) builds `projectionVersion(BookmarkProjectionTable)`, which is that table plus the two shared control tables. `AppDatabase` composes those versions into the one physical schema. A domain never imports the app's database: [`test/replication-import-boundary.test.ts`](../test/replication-import-boundary.test.ts) resolves the TypeScript program rooted at `src/replication` and asserts that every project file it reaches stays inside that directory. The resolved closure covers value and type imports/re-exports, literal dynamic imports, path aliases, side-effect imports, and absolute paths; a computed dynamic import is not statically resolvable, so the guard does not claim to catch arbitrary runtime import expressions, and the current core has none.

The physical account database is `account-projection`, scoped by the existing address resolver to `account:["<server>","<user>"]:account-projection`. It is deliberately distinct from the older unmerged P05/P06 `projection` database, which this stack never opens, migrates, or deletes. A physical database name is never used as a native EventLog store ID.

[`src/replication/browser/AccountProjection.ts`](../src/replication/browser/AccountProjection.ts) constructs one lazy owner per account runtime and exposes it as the `ProjectionDatabase<Version>()` service. Every instantiation uses the same runtime service key; the version is a phantom type used to type the caller's table set, not a second owner. That is what lets the account runtime provide one opened owner to resources typed with different narrow versions. Construction and Layer building open nothing; the first persistent read, write-materialization, or rebuild opens one connection for all concurrent users. The observable session is `Uninitialized | Opening | Open | ReloadRequired | Failed | Released`.

- Acquisition is single-flight. A first acquisition writes `Opening`, forks the open in the owner scope, and shares one deferred. Cancelling one waiter leaves the open alive; cancelling every waiter does not poison a later caller.
- `use` revalidates the session after user work, so a native `versionchange` cannot return a stale success. `VersionChange`, `VersionTooNew`, and `Blocked` become visible `ReloadRequired` states; an ordinary open failure is terminal and visible. Release is terminal, settles waiters, and closes a late native success instead of reviving the owner.
- Identity/owner startup requires the Web Locks path in the browser ([`BrowserPlatform.ts`](../src/app/BrowserPlatform.ts)); without `navigator.locks` it fails explicitly with `IdentityLockUnavailable`. The per-instance semaphore fallback is not cross-tab coordination. Do not claim the browser demo works without Web Locks while account identity startup requires them.
- Because this is a fresh local demo, an older derived database is not migrated, upgraded, or auto-cleared. A missing store or a newer version surfaces as a visible reload/blocked state, never as silent repair or a memory fallback.

## 3. Declaring a projection

The explicit native table stays the single source of native key, index, and namespace truth; the projection factory never rewrites it or derives storage from a row schema. A table is usable only when its native version declares it and it has a string `namespace` field, the key path `["namespace", key]`, a `byNamespace` index, no auto-increment key, and an environment-free table schema. The namespace and key schemas must be identity-encoded strings: `String`, a string `Literal`, a `TemplateLiteral`, or a union of those, with no transform, because the stored value is read back by string lookup. An encoded union node is rejected even when its decoded values are strings, and a numeric or transformed key needs an explicit string storage field; a custom domain maps its original numeric or composite event key to a string `rowKey`. The factory checks both the shape and the exact identity at construction: the `table` you pass must be the same value the `version` declares under that name, so a structurally similar lookalike fails with `ProjectionConfigError` (`not-in-version`), and a shared control table fails as `reserved-table`. Queries and writes use the version's table, not a stand-in schema.

`Projection.eventRow` is the ordinary path for an EventRow whose single string key is also a stored field. Import the factory namespace and pass the version value, its table, and the content schema version. [BookmarkMaterializer.ts](../src/bookmarks/BookmarkMaterializer.ts) supplies only the unchanged `BookmarkRow.v1` schema and its table:

```ts
import * as Projection from "../replication/projection/Projection.ts"

export const BookmarkProjectionDomain = Projection.eventRow(BookmarkRow, {
  version: BookmarkProjectionVersion,
  table: BookmarkProjectionTable,
  schemaVersion: 1,
})
```

The factory owns relevance (`entry.event === row.tag`), the row key, malformed-key rejection, payload and conflict decoding, the native `EventRow` conflict resolver, and namespaced read/write/clear calls. It decodes the stored entry and every conflict before calling `EventRow.handler`, so a malformed payload is a typed `ProjectionError` instead of a defect. A set whose native primary key disagrees with the row key is also a typed prepare failure. A patch never creates a row, a remove deletes it, and a key the row schema cannot represent is an absent read and a delete no-op. The stored row is the table's decoded native row, and the EventRow output fields must agree with that row.

`Projection.eventRow` rejects a declared or composite key and a non-string key with `ProjectionConfigError`; those resources need a custom domain. `Projection.make` supports that domain. It takes the same `version`, `table`, and `schemaVersion` plus `isRelevant`, `keyOf`, and `prepare`, and owns only the namespaced storage half against the same explicit table. Its row is the table's decoded native row, so `keyOf`, `prepare`, and the returned domain cannot claim stripped or extra fields. Character presence/outfits is the concrete custom example. [`test/event-row-projection.test.ts`](../test/event-row-projection.test.ts) covers both entry points, exact table identity, custom-row typing, namespace isolation, LWW conflict resolution, malformed payloads, the malformed-key no-op, and a serviceful row decoder over a plain native table.

A payload schema's `DecodingServices` stays on the generated domain rather than being erased. `makeProjectionMaterializer` captures that environment once and provides it to `prepare`, and `makeProjectionRuntime` captures the materializer's environment once at construction, so applies, reads, and rebuilds are environment-free afterwards. The runtime layer and the replica layer carry the service requirement, and the caller supplies it with `Layer.provide`; the composition supports a serviceful row decoder on that path. The serviceful-rows section of [`test/event-row-projection.test.ts`](../test/event-row-projection.test.ts) exercises the domain's requirement and plain-table storage at the factory boundary.

The `directory-cache` table also declares `projectionVersion(...)` and shares the control tables, even though its repository reads and writes only its singleton row; the repository never applies projection progress.

## 4. Apply, read, and rebuild

[`src/replication/projection/ProjectionMaterializer.ts`](../src/replication/projection/ProjectionMaterializer.ts) implements one resource's derived view over the native journal. [`src/replication/projection/ProjectionRuntime.ts`](../src/replication/projection/ProjectionRuntime.ts) supplies lazy per-replica acquisition, apply-first reads, post-commit refresh, and a coarse change stream.

Apply proceeds in this order:

1. Take `journal.withLock(storeId)`. When Web Locks exist this is the cross-tab section; otherwise the journal's own per-instance semaphore applies, which is why the revision CAS below is the real fence.
2. In one read-only transaction, read the resource's `projection-meta` and full `projection-progress` set. If meta is absent, also read orphan rows so a lost meta row cannot silently adopt the wrong rows.
3. Read and sort the full durable journal, filter to the domain's relevant events, and compute entries missing from durable progress. Validate the derived content schema version and fail `ProjectionRepairRequired` if progress names an entry no longer in the journal.
4. Prepare all row changes outside IndexedDB: decode payloads, run the native `EventRow` handler (set/patch/remove), resolve conflicts against the full journal, and read affected current rows. A patch never creates a row; a missing row stays a no-op.
5. Open one read-write transaction over the resource rows, progress, and meta. Re-read meta, recheck the content schema for an ordinary apply, and require the meta revision to equal the snapshot revision. Abort and retry if it moved. Write the prepared rows, insert one progress row per applied entry, and write `revision + 1`.
6. Publish a committed change only after the transaction commits, and only for a real apply or rebuild. A no-op with nothing missing publishes nothing.

A stale prepared apply or rebuild loses the revision CAS and retries from a fresh snapshot, up to four attempts. Persistent contention becomes a visible `ProjectionError`, not an overwrite. Rebuild uses the same single transaction: it clears only this resource namespace's rows and progress, re-derives them from the journal, and writes a revision above both the durable and already-observed revision. It does not touch another resource's namespace or meta row.

Reads always reconcile first: `runtime.all` applies missing entries and then reads persisted rows. `runtime.persisted` reads durable rows without another apply; the persistent character uses it after a structured write to compose presence and record the pending directory row. `Mutation.ClientLifecycle.afterWrite` runs only after the native journal commit; a failed projection refresh is caught, logged, and published as a change so mounted queries re-run and the storage failure surfaces as a visible read/Atom error. It never rolls back the committed journal entry and never retries the mutation.

The protocol is deliberately not a cursor or a wall-clock cache:

- every apply reads and sorts the full durable journal;
- every entry resolves conflicts by scanning the full journal, so a cold apply or rebuild is quadratic in the number of relevant entries in the worst case;
- the applied progress set grows one durable row per applied entry, so the control read grows with the journal;
- reads still have to reconcile before they can serve the derived rows.

## 5. Composing an ordinary vertical

`BrowserReplica.accountResource(ownerLayer, { name, resource, compaction })` binds the account owner to one resource, its key, identity storage key, compaction, and an always-online sync policy. [`BrowserReplica.persistent`](../src/replication/BrowserReplica.ts) is the ordinary constructor for a projection-backed vertical: the caller supplies the definition, the typed runtime service and its `make` function, the handler layer, and an always-explicit `locals` layer (pass `Layer.empty` when there is none).

The constructor reads `BoundOwner` and the account's `ProjectionDatabase<Version>()`, calls `runtime.make({ account, owner, platform })`, and builds the runtime service layer. `persistent` then:

- provides that runtime service to handlers, queries, and locals;
- installs the default journal-first lifecycle, whose `afterApply` is a no-op (it runs before the journal commit) and whose `afterWrite` awaits the runtime's materialization;
- defaults `changes` to the runtime's own committed/journal/session stream;
- defaults replay to nothing, because structured rows come from the durable projection. A vertical opts into specific volatile tags explicitly; the character replays only `CharacterDocumentUpdated.v1`.

A vertical can override the lifecycle or the change stream when it has a genuine extra concern; the character does so to skip structured materialization for text-only document writes and to record the pending directory row. Rejecting the committed write is not one of the options: a projection failure cannot be a domain mutation rejection. The default lifecycle and the shipped character override catch the typed projection/cache failures after commit; a custom override can still defect or interrupt like any Effect, so that override owns its guarantee.

[`test/persistent/fixture.ts`](../test/persistent/fixture.ts) is the complete ordinary example: model, EventRow, mutation, query, definition, descriptor, explicit table, version, `Projection.eventRow` domain, typed runtime service and `make`, journal-only write handler, projection-read query handler, and the `BrowserReplica.persistent` composition. It is an independent test composition with its own native schema, owner, and policy; it is not registered in `AppDatabase`/`AppReplicas` or served by the product. The shipped verticals and account runtime exercise the real roots. [`test/persistent/vertical.test.ts`](../test/persistent/vertical.test.ts) drives it end to end: post-commit materialization, durable rows across reopen, recovery of cleared rows, explicit rebuild preserving the journal, a storage failure that never rejects the committed write, the committed change stream, and policy/server registration.

[`test/browser-replica-persistent.test.ts`](../test/browser-replica-persistent.test.ts) covers the constructor itself: journal-first ordering, no materialization for a rejected mutation, lifecycle override, runtime services visible to locals, the default change stream, replay defaults and overrides, typed runtime capability and error channels, custom lifecycle `E`/`R` typing, and a mounted definition-bound command plus reactive query over the independent Note layer (family retention, bound surface, write, and the observed committed projection change).

All three application verticals compose through `BrowserReplica.persistent`. The explicit `layerMemory` adapters still use `BrowserReplica.layer` with `replayAll`; they are test/oracle adapters and never a storage fallback.

## 6. Verticals

### Bookmarks

[`BookmarksReplica.ts`](../src/bookmarks/BookmarksReplica.ts) composes `BrowserReplica.persistent` with the account owner and passes `BookmarksRuntime.make`; [`BookmarkHandlers.ts`](../src/bookmarks/BookmarkHandlers.ts) keeps the native write handler journal-only and reads through the projection runtime; [`BookmarkMaterializer.ts`](../src/bookmarks/BookmarkMaterializer.ts) delegates decode/conflict/storage to `Projection.eventRow` with the unchanged `BookmarkRow.v1` schema and `bookmark-resource` table. A bookmark is one row keyed by target character ID under the account namespace. Bookmark authorization is ownership of the bookmark store, not access to the target character.

### Characters and outfits

[`CharacterMaterializer.ts`](../src/character/CharacterMaterializer.ts) supplies a custom `Projection.make` domain: character presence folds through a `modify` prepared operation so pre-base patches and removals keep their domain meaning, and outfits use the declared native `OutfitRow.keyOf` as the physical row key. [`CharacterProjection.ts`](../src/character/CharacterProjection.ts) keeps presence as `base | patched | removed`: a set establishes a base, a patch never creates a base or resurrects a removal, and a later set in journal order is the only resurrection path. The persistent character read composes journal presence with the trusted directory seed; a journal base wins, a removal is final, and pre-base patches only dress the seed.

`Projection.make` owns only the namespaced read/write/clear half. Presence composition, composite outfit identity, the known-outfit set, Yjs document behavior, and per-tab semantics stay in the character files and are unchanged by the factory.

Only `WriteCharacter` and `WriteOutfit` await post-commit materialization. A text-only document update does not scan the structured journal on write. Document updates are replayed into the live Y.Doc. The Y.Doc, bridge diagnostics, and seed belong to the character replica scope; a projection rebuild leaves all of them in place.

### Preferences

[`PreferenceMaterializer.ts`](../src/preferences/PreferenceMaterializer.ts) now delegates to `Projection.eventRow` and stores only explicit `UserPreferenceAssignment.v1` rows in `preference-resource`. The three defaults are never materialized: [`preferenceValuesOf`](../src/preferences/PreferenceProjection.ts) merges the current defaults under the persisted assignments on every read, so a later default change is not frozen into a row and an explicit assignment equal to today's default still persists. Native EventRow semantics are preserved: patch never creates, remove deletes, and a patch ordered after a remove does not resurrect. [`PreferencesServer.ts`](../src/preferences/PreferencesServer.ts) stays set-only and journal-only; the read query still returns the full boolean record.

### Directory cache

[`src/directory/Cache.ts`](../src/directory/Cache.ts) stores one typed singleton: the last accepted server snapshot, tagged overlays (`pending | awaitingCanonical | settled`), a monotonic counter, and the last applied snapshot ticket. Every write runs in one read-write transaction that re-reads the durable model, so two tabs or a late snapshot cannot overwrite a peer's pending row with a stale copy. `beginSnapshot` and `commitSnapshot` order responses; an older response is ignored.

Membership and roles come only from an accepted complete snapshot. Overlays cover only IDs already in that snapshot and never add a member. A complete snapshot that omits a character is a revocation, not an unknown row; a filtered query is not membership evidence. Inactive rows are read from the table only. The directory path opens no character journal and activates no character replica; the active-character binding performs the one pending-scalar check and records the projected presence. A directory-only route mounts no character replica.

Refresh runs on open, manual refresh, reconnect, visible resume, and every 30 seconds while visible and online. Peer hints reload only the cache table. After a rare crash, inactive badges show the last-known snapshot/overlay until the character is opened or its rows are rebuilt. A `CacheInvalid` decode failure is a blocking error with manual derived-database reset guidance even offline. There is no automatic network repair, cache delete, or memory fallback.

## 7. App composition and registration

The app roots are explicit and vertical-agnostic:

- [`AppDatabase.ts`](../src/app/AppDatabase.ts) owns the native version, the physical schema, and the account database address.
- [`AppReplicas.ts`](../src/app/AppReplicas.ts) owns the browser-safe contract map `ApplicationReplicaContracts` and derives `ApplicationDefinition` from the declared mutations, rejecting duplicate event tags at module load. It contains no storage, transport, or policy.
- [`AppRuntime.ts`](../src/app/AppRuntime.ts) owns `AccountRuntime` (one protocol, projection owner, and directory cache service per server/account), the per-vertical `ProjectionDatabase` providers, and the atom graph. `accountReplica({ layer, spaceId, definition })` keeps a stable graph and a definition-scoped `Bound` surface per account, so a selector or command cannot build a second runtime for the same account/store. The React hooks in [`ReplicaReact.ts`](../src/replication/ReplicaReact.ts) consume only that narrowed surface.
- [`AppServer.ts`](../src/app/AppServer.ts) checks descriptor/definition agreement, binds the database to each feature policy, and installs the same options in `SyncServer.layer` and `ServerStore.layer`. `Server.ts` supplies storage and the WebSocket protocol.

[`ReplicaAtom`](../src/replication/ReplicaAtom.ts) is generic over any `BrowserReplica.Service` layer. `ReplicaAtom.make` builds one runtime for one bound store; `bind` narrows query and command operations to the definition; the family retention keeps the graph alive while a runtime is reachable. The app names one `accountReplica` entry per vertical and exposes `replicaAtoms.bookmarks(account)` etc. A query atom carries the query error; a command atom carries the mutation rejection and the native journal error (`EventJournal.EventJournalError`). A vertical's React hook uses only `useReplicaQuery`/`useReplicaCommand` and native EventRow payloads; it does not depend on whether the replica is persistent or an explicit memory adapter.

App-specific consumption lives under `src/app`: [`CharacterHooks.ts`](../src/app/CharacterHooks.ts), [`bookmarks/useBookmarks.ts`](../src/app/bookmarks/useBookmarks.ts), and [`bookmarks/BookmarksPanel.tsx`](../src/app/bookmarks/BookmarksPanel.tsx). Domain folders keep the definitions, handlers, projections, and replica composition. `CharacterRuntime` binds `CharacterDefinition` on the same graph and keeps its Yjs document, diagnostics, and directory binding as custom views beside the bound surface. The directory runtime's account parameter is the replication `ReplicaScope`, not an app-specific account key.

Authorization is one `ResourcePolicy` object: `exists`, `authorizeRead`, and `authorizeWrite` per resource. [`src/replication/server/ResourcePolicy.ts`](../src/replication/server/ResourcePolicy.ts) routes a store ID through the same parsed resource keys as the wire contract, and denies an unknown or ambiguous ID. Before a write policy runs, the descriptor's `validateEntry` checks the decoded event's primary key and resource membership. `AppServer` binds the account ownership policy to preferences and bookmarks and the character access policy to characters; [`SyncAuthorization.ts`](../src/server/SyncAuthorization.ts) turns a denial into the native authorization error and records a rejected write.

## 8. Cross-tab, offline, and resume

Cross-tab propagation reuses the existing channels:

- journal writes post a payload-free hint on `effect-eventlog-hints:<database>` after the durable commit;
- receivers reread the durable journal and apply missed entries serialized against the live handlers; a redundant hint is harmless, and a lost hint is corrected by any later hint or read because reads reconcile;
- resume signals are the existing `window` focus, `pageshow`, and visible `visibilitychange` events;
- directory peer hints reload the typed cache table only.

There is no new worker, channel, multiplexer, keyed observer, or owner state machine. A suspended tab rechecks durable state on resume. A hint during initial replay is handled by the consumer ordering in the replica's replay selection.

A structured local mutation commits the journal, awaits projection materialization, and returns without waiting for the network. A document-only mutation commits the journal and updates the live Y.Doc without scanning the structured journal. The normal UI therefore reads its own write immediately. Explicit **Go offline** is a per-tab session-storage flag that pauses sync for that character; it never pauses browser networking, and it survives reloads of that tab. Pending uploads remain journal state and are counted through the existing remote checkpoint. A rare storage failure is an explicit reload/rebuild state; it is not a false rollback, not a duplicate write, and not proof that a healthy journal commit failed.

## 9. Failure and recovery contract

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

There is no destructive journal-discard path: no scheduled-discard helper, startup discard hook, or discard address key exists, and nothing deletes a journal or IndexedDB database at runtime. The only developer reset is deleting the local `account-projection` database; never delete `character-journal:*` databases or pending uploads.

## 10. Persistence costs and prior measurement

The refactor changed where projection code lives and how it is constructed; it did not change the apply/read/rebuild algorithm. The following numbers were measured before the refactor on that same protocol through the production bookmark projection, real Chromium IndexedDB, `makeAccountProjection`, the version 1 schema, `makeBookmarkProjection`, and `makeProjectionRuntime`. They were not re-run for the refactored tree, so they are prior evidence for the protocol, not a claim about the new file layout.

Medians in milliseconds, with observed min–max in parentheses. Cold and rebuild used 3 samples; warm and append used 5 samples. N is the number of distinct raw durable journal entries, each with a fixed 53-byte encoded `BookmarkRow.v1` payload.

| Operation                           | N=10          | N=100            | N=1000              |
| ----------------------------------- | ------------- | ---------------- | ------------------- |
| cold initial apply                  | 2.9 (2.6–4.4) | 16.8 (16.4–17.8) | 172.1 (169.7–178.2) |
| warm no-missing apply               | 1.4 (1.2–1.4) | 9.7 (9.4–9.7)    | 92.1 (91.5–92.8)    |
| warm persisted read                 | 0.6 (0.5–0.6) | 2.4 (2.3–2.6)    | 20.3 (19.9–20.6)    |
| runtime apply-first read            | 1.8 (1.8–1.9) | 12.2 (11.4–12.6) | 111.7 (105.7–121.7) |
| one local append: journal commit    | 0.4 (0.4–0.5) | 0.5 (0.4–0.7)    | 0.6 (0.6–0.8)       |
| one local append: post-commit apply | 2.0 (1.8–2.3) | 10.4 (9.9–20.0)  | 93.6 (92.4–106.0)   |
| one local append: read              | 0.6 (0.6–0.6) | 2.4 (2.3–2.5)    | 20.3 (19.9–20.6)    |
| explicit rebuild                    | 7.3 (7.0–7.9) | 38.3 (37.2–39.4) | 384.2 (377.1–403.4) |

Read/scan attribution at N=1000 (harness wrappers around the journal and IndexedDB, not a production counter API):

| Operation                             | Journal reads | Journal rows scanned | Row reads                   | Rows written                            |
| ------------------------------------- | ------------- | -------------------- | --------------------------- | --------------------------------------- |
| warm no-missing apply                 | 1             | 1000                 | 1001 (meta + 1000 progress) | 0                                       |
| warm persisted read                   | 0             | 0                    | 1001 (meta + 1000 rows)     | 0                                       |
| runtime apply-first read              | 1             | 1000                 | 2002 (both spans)           | 0                                       |
| one appended entry: post-commit apply | 1             | 1001                 | 1002                        | 3 (row, progress, meta)                 |
| explicit rebuild                      | 1             | 1006                 | 1007                        | 2013 (1006 rows, 1006 progress, 1 meta) |

The key distinction is that a warm apply scans and sorts the whole journal but materializes zero bookmark rows, while a persisted read reads zero journal entries but hydrates every persisted row. The runtime read is both spans in sequence. Progress is one durable row per applied entry, not a fixed count.

The measurements support only bounded, single-machine statements: the production bookmark projection can apply and read 10/100/1000 raw durable entries at these costs, a warm apply is dominated by the full journal scan/sort, a persisted read avoids journal I/O, an append costs one row/progress/meta commit then a full re-apply, rebuild is the most expensive path, and rebuild does not touch journal IDs, pending uploads, siblings, or meta namespace. They do not support route latency, app startup, UI responsiveness, end-to-end sync latency, or a before/after improvement claim. They exclude the app UI, authentication, network, remote replication, Yjs replay, the `SyncStatus` poll, the BroadcastChannel hint wrapper, private mode, eviction, power loss, Firefox, and WebKit. There is no 100k-entry stress test, disk-byte accounting, or production-bundle comparison.

Read this plainly: at 1000 entries the measured runtime read is about 112 ms, and the remaining cost is the reconciliation scan, not an instant cache.

## 11. Verification pointers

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

The final verification recorded 325 unit tests across 51 files (repeated after formatting), typecheck exit 0, `pnpm lint` exits 0 with warning classes remaining, `pnpm format:check` clean across 196 files, `git diff --check` clean, and build success. Native Chromium single-worker development run: 57 passed plus 1 production-only skip, 0 failed, 0 retries; production offline shell: 1 passed; isolated pending-upload: 2 passed. Test fixtures used temporary SQLite files only; no real database was reset. These are Chromium-only single-worker results with no Firefox, WebKit, private-mode, storage-eviction, or power-loss guarantee. The non-gating `pnpm lint:effect` audit retains exactly the baseline 11 intentional test errors in the same five files (18 warnings, 48 advisory messages now versus 44 before) and exits 1 at baseline too; there are no new errors or warnings in the new persistent-constructor test and no new production diagnostics. The four added advisories are schema messages. The refactored tree adds [`test/event-row-projection.test.ts`](../test/event-row-projection.test.ts), including the serviceful-rows regression and exact-table/identity-key checks, [`test/browser-replica-persistent.test.ts`](../test/browser-replica-persistent.test.ts), [`test/persistent/vertical.test.ts`](../test/persistent/vertical.test.ts), and [`test/replication-import-boundary.test.ts`](../test/replication-import-boundary.test.ts), and updates the existing projection tests to the narrow `projectionVersion` and `ProjectionControls` contracts. Historical measurements were not re-run, and no new performance claim comes from this run.

Chromium-only, single-worker E2E, and the previously known unverified surfaces still apply: fresh-open `VersionTooNew` and `Blocked` are owner-unit rather than actual-UI, private mode, storage eviction, physical power loss, Firefox, and WebKit are unverified, and the parallel auth/identity-lock flakes remain known and unproven. There is no CI and no automatic merge. The measurement harness is external, not a repository script.
