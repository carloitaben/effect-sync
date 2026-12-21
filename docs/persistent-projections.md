# Persistent projections: architecture and limits

Status: current contract for the working tree; verification evidence and limits are in §11. This is not a latency budget or old-client compatibility promise.

This document records how derived browser state is declared, written, read, rebuilt, and registered today. Physical schema evolution uses append-only migrations for added tables/indexes or incompatible storage semantics; incompatible resource projection semantics bump that resource's semantic version and trigger its rebuild. Physical V1-to-V2 upgrades are one-way: old binaries cannot reopen V2 data, and a Git revert alone cannot restore compatibility. Newer persisted versions are never downgraded: close/reload old tabs and run compatible code. Per-resource rebuild is the normal recovery path. Whole account-database reset is a last resort because directory-cache membership is server-derived and cannot be reconstructed from EventLog offline.

## 1. Authority and layers

The durable EventLog journal is the sole authority for replicated state. Browser resource projections are derived, local, and rebuildable from their journals; the directory cache is the exception, containing server-derived membership that cannot be rebuilt from EventLog offline. No projection row or directory overlay authorizes access. The server keeps the canonical event log and its own SQL authorization/projection data; browser derived storage is never shipped to the server.

```mermaid
flowchart TD
  UI["React atoms and editor"] -->|"query / mutation"| BR["BrowserReplica.persistent<br/>one bound store"]
  BR --> EL["Effect EventLog<br/>native handlers + validation"]
  EL --> J[("IndexedDB journal<br/>per account or character")]
  EL --> SYNC["Sync client"]
  SYNC --> SERVER["Sync server<br/>authorization + SQLite"]
  BR --> PROJ["projection service<br/>ProjectionDefinition"]
  PROJ --> MAT["ProjectionMaterializer<br/>prepare + revision CAS"]
  J -->|"full journal read"| MAT
  MAT --> DB[("account-projection<br/>AppDatabase schema<br/>rows + progress + meta")]
  MAT -->|"post-commit change"| UI
  DB -->|"apply-first read"| UI
```

- **Journal durability:** a completed local mutation commits the native journal before any projection work. A projection failure never rolls the journal back, never deletes entries, and never retries the mutation as a duplicate write.
- **Derived durability:** the browser projection is a second IndexedDB database. Resource rows are re-derived from journals; the directory cache is server-derived and cannot be reconstructed offline. Pending uploads, remote checkpoints, offline markers, and identity live in the journal or key-value storage, not in the derived database. Resetting the whole account database loses the directory snapshot until network refresh.
- **Live documents:** character text is a Yjs `Y.Doc` reconstructed from durable `CharacterDocumentUpdated.v1` events. The document itself is per-tab ephemeral memory, not a persisted projection row. Yjs compaction shapes replay delivery; it does not make the document a database.
- **Authentication:** Better Auth identifies the user; server-side SQL authorization decides access. Projection caches, directory snapshots, and local overlays never grant a role or membership.

## 2. The app's local database

[`src/app/AppDatabase.ts`](../src/app/AppDatabase.ts) is the composition root for native browser storage. `AppProjectionVersion` declares the current native tables; append-only physical migrations introduce stores and indexes. IndexedDB declares nothing by itself, so the schema duplicates the table and index list intentionally.

| Store                 | Shape                                     | Purpose                                                       |
| --------------------- | ----------------------------------------- | ------------------------------------------------------------- |
| `bookmark-resource`   | `[namespace, characterId]`, `byNamespace` | Derived bookmark rows                                         |
| `character-resource`  | `[namespace, rowKey]`, `byNamespace`      | Character presence plus outfit rows per character journal     |
| `preference-resource` | `[namespace, setting]`, `byNamespace`     | Explicit preference assignments only; defaults are never rows |
| `directory-cache`     | singleton key `directory`                 | Last accepted snapshot, overlays, counter, snapshot ticket    |
| `projection-meta`     | key `namespace`                           | Derived content schema version and durable revision           |
| `projection-progress` | `[namespace, entryId]`, `byNamespace`     | Durable applied journal entry IDs                             |

A resource module declares only its own table and a narrow version: [`src/bookmarks/BookmarkProjection.ts`](../src/bookmarks/BookmarkProjection.ts) builds `Projection.version(BookmarkProjectionTable)`, which is that table plus the two shared control tables. `AppDatabase` composes the resource tables themselves into the one physical schema. A domain never imports the app's database: [`test/replication-import-boundary.test.ts`](../test/replication-import-boundary.test.ts) resolves the TypeScript program rooted at `src/replication` and asserts that every project file it reaches stays inside that directory. The resolved closure covers value and type imports/re-exports, literal dynamic imports, path aliases, side-effect imports, and absolute paths; a computed dynamic import is not statically resolvable, so the guard does not claim to catch arbitrary runtime import expressions, and the current core has none.

The physical account database is `account-projection`, scoped by the existing address resolver to `account:["<server>","<user>"]:account-projection`. It is deliberately distinct from the older unmerged P05/P06 `projection` database, which this stack never opens, migrates, or deletes. A physical database name is never used as a native EventLog store ID.

[`src/replication/browser/AccountProjection.ts`](../src/replication/browser/AccountProjection.ts) constructs one lazy owner per account runtime and adapts it into one non-version-parameterized `ProjectionDatabase` capability. The service key carries no version, because a version-parameterized tag would be fiction: one owner serves every resource. Instead each projection calls `use(requestedVersion)`, and the capability compares the requested version's table declarations with the exact table objects on the opened query builder — identity, not a structural lookalike — before the callback runs. A missing table or a same-name different-schema table fails with typed `ProjectionDatabaseMismatch` before any row, progress, or meta write. A narrow request against an owner that declares more tables is accepted; a request that requires a table the owner does not declare fails. That is a capability check, not an audit of the physical object stores and not authorization: the composition root still opens the account database, and the same schema under the wrong account is a composition bug this check cannot see.

Construction and Layer building open nothing; the first persistent read, write-materialization, or rebuild opens one connection for all concurrent users. The observable session is `Uninitialized | Opening | Open | ReloadRequired | Failed | Released`. `Context` holds one provider per key, so merging two capability layers follows the ordinary last-provider-wins rule; the winner is not trusted, because every `use` rechecks the actual tables, so an incompatible winner fails visibly instead of serving rows.

- Acquisition is single-flight. A first acquisition writes `Opening`, forks the open in the owner scope, and shares one deferred. Cancelling one waiter leaves the open alive; cancelling every waiter does not poison a later caller.
- `use` revalidates the session after user work, so a native `versionchange` cannot return a stale success. `VersionChange`, `VersionTooNew`, and `Blocked` become visible `ReloadRequired` states; an ordinary open failure is terminal and visible. Release is terminal, settles waiters, and closes a late native success instead of reviving the owner.
- Identity/owner startup requires the Web Locks path in the browser ([`BrowserPlatform.ts`](../src/app/BrowserPlatform.ts)); without `navigator.locks` it fails explicitly with `IdentityLockUnavailable`. The per-instance semaphore fallback is not cross-tab coordination. Do not claim the browser demo works without Web Locks while account identity startup requires them.
- Physical changes adding stores/indexes or incompatible storage semantics use append-only migrations. Incompatible resource projection semantics bump that resource's semantic version and rebuild only that resource. A newer persisted semantic version is never downgraded; compatible code must be used. Older tabs must reload after an upgrade. Missing stores, blocked upgrades, and newer databases fail visibly, never through silent deletion or a memory fallback.

## 3. Declaring a projection

The explicit native table stays the single source of native key, index, and namespace truth; the projection factory never rewrites it or derives storage from a row schema. A table is usable only when its native version declares it and it has a string `namespace` field, the key path `["namespace", key]`, a `byNamespace` index, no auto-increment key, and an environment-free table schema. The namespace and key schemas must be identity-encoded strings: `String`, a string `Literal`, a `TemplateLiteral`, or a union of those, with no transform, because the stored value is read back by string lookup. An encoded union node is rejected even when its decoded values are strings, and a numeric or transformed key needs an explicit string storage field; a custom domain maps its original numeric or composite event key to a string `rowKey`. The factory checks both the shape and the exact identity at construction: the `table` you pass must be the same value the `version` declares under that name, so a structurally similar lookalike fails with `ProjectionConfigError` (`not-in-version`), and a shared control table fails as `reserved-table`. Queries and writes use the version's table, not a stand-in schema.

`Projection.eventRow` is the ordinary path for an EventRow whose single string key is also a stored field. Import the factory namespace and pass the version value, its table, and the content schema version. [BookmarkProjection.ts](../src/bookmarks/BookmarkProjection.ts) supplies only the unchanged `BookmarkRow.v1` schema and its table:

```ts
import * as Projection from "../replication/projection/Projection.ts"

export const BookmarkProjection = Projection.eventRow(BookmarkRow, {
  version: BookmarkProjectionVersion,
  table: BookmarkProjectionTable,
  schemaVersion: 1,
})
```

The factory owns relevance (`entry.event === row.tag`), the row key, malformed-key rejection, payload and conflict decoding, the native `EventRow` conflict resolver, and namespaced read/write/clear calls. It decodes the stored entry and every conflict before calling `EventRow.handler`, so a malformed payload is a typed `ProjectionError` instead of a defect. A set whose native primary key disagrees with the row key is also a typed prepare failure. A patch never creates a row, a remove deletes it, and a key the row schema cannot represent is an absent read and a delete no-op. The stored row is the table's decoded native row, and the EventRow output fields must agree with that row.

`Projection.eventRow` rejects a declared or composite key and a non-string key with `ProjectionConfigError`; those resources need a custom domain. `Projection.make` supports that domain. It takes the same `version`, `table`, and `schemaVersion` plus `isRelevant`, `keyOf`, and `prepare`, and owns only the namespaced storage half against the same explicit table. Its row is the table's decoded native row, so `keyOf`, `prepare`, and the returned domain cannot claim stripped or extra fields. Character presence/outfits is the concrete custom example in [`CharacterProjection.ts`](../src/character/CharacterProjection.ts). [`test/event-row-projection.test.ts`](../test/event-row-projection.test.ts) covers both entry points, exact table identity, custom-row typing, namespace isolation, LWW conflict resolution, malformed payloads, the malformed-key no-op, and a serviceful row decoder over a plain native table.

Both factories return the settled `ProjectionDefinition`, not a raw runtime. It carries the validated native domain plus the ordinary consumption surface: `get` (validated service accessor), `all` (apply-first), `persisted` (durable rows without another apply), `changes` (coarse invalidation), `rebuild`, and `build` (what the persistent constructor calls). The service key is the native table literal and the definition captures a frozen contract, so a provider from a same-named table with a different definition fails `ProjectionProviderMismatch` on `get`, `all`, `persisted`, `changes`, and `rebuild`. `service` itself is `@internal` provisioning, not a feature read API.

A payload schema's `DecodingServices` stays on the generated domain rather than being erased. The materializer captures that environment once and provides it to `prepare`, and `ProjectionDefinition.build` captures the materializer's environment once at construction, so applies, reads, and rebuilds are environment-free afterwards. The projection definition and the replica layer carry the service requirement, and the caller supplies it with `Layer.provide`; the composition supports a serviceful row decoder on that path. The serviceful-rows section of [`test/event-row-projection.test.ts`](../test/event-row-projection.test.ts) exercises the domain's requirement and plain-table storage at the factory boundary.

Two factory internals are worth naming because they look like shortcuts. The factory inspects the native key AST to accept only identity-encoded strings — no encoded union node, no declared or composite key — because the native `EventRow` metadata exposes no convenient public key-kind API. And the namespaced storage half is one localized `StorageView` cast over the native `IndexedDbQueryBuilder`: the generic native table cannot resolve its own index and key generics, so the factory supplies the validated `["namespace", key]` shape there and nowhere else.

The `directory-cache` table also declares `projectionVersion(...)` and shares the control tables, even though its repository reads and writes only its singleton row; the repository never applies projection progress.

## 4. Apply, read, and rebuild

[`src/replication/projection/ProjectionMaterializer.ts`](../src/replication/projection/ProjectionMaterializer.ts) implements one resource's derived view over the native journal. [`src/replication/projection/ProjectionRuntime.ts`](../src/replication/projection/ProjectionRuntime.ts) supplies lazy per-replica acquisition, apply-first reads, post-commit refresh, and a coarse change stream; `ProjectionDefinition.build` wires the two together for one definition, and the persistent constructor provides the result.

Apply proceeds in this order:

1. Take `journal.withLock(storeId)`. When Web Locks exist this is the cross-tab section; otherwise the journal's own per-instance semaphore applies, which is why the revision CAS below is the real fence.
2. In one read-only transaction, read the resource's `projection-meta` and full `projection-progress` set. If meta is absent, also read orphan rows so a lost meta row cannot silently adopt the wrong rows.
3. Read and sort the full durable journal, then validate progress integrity before any automatic lower-to-higher semantic-version rebuild. Progress naming an entry no longer in the journal fails with `ProjectionRepairRequired`; it is not silently discarded by rebuild. Missing metadata is uninitialized only when progress, rows, and any already-observed revision also show no prior materialization; otherwise it requires explicit repair.
4. Prepare all row changes outside IndexedDB: decode payloads, run the native `EventRow` handler (set/patch/remove), resolve conflicts through the snapshot event/key index while retaining native semantics, and read affected current rows. A patch never creates a row; a missing row stays a no-op.
5. Open one read-write transaction over the resource rows, progress, and meta. Re-read meta, recheck the content schema for an ordinary apply, and require the meta revision to equal the snapshot revision. Abort and retry if it moved. Write the prepared rows, insert one progress row per applied entry, and write `revision + 1`.
6. Publish readiness/change only after the transaction commits. The first successful apply writes metadata (including for an empty journal) at revision 1 in the same transaction, then notifies once. A warm no-op does not write, increment the revision, or publish.

A stale prepared apply or rebuild loses the revision CAS and retries from a fresh snapshot, up to four attempts. Persistent contention becomes a visible `ProjectionError`, not an overwrite. Rebuild uses the same single transaction: it clears only this resource namespace's rows and progress, re-derives them from the journal, and writes a revision above both the durable and already-observed revision. It does not touch another resource's namespace or meta row.

`projection.all` and `projection.get` are validated persisted readers: they do not reconcile. The public `ProjectionDefinition.all` remains apply-first, so ordinary queries initialize/reconcile before reading and a new empty resource works. `persisted` skips apply and requires complete, compatible metadata; it never equates missing metadata with a healthy empty projection. This is the last materialized view, not a claim of remote or current freshness. A failed or interrupted initial apply cannot be presented as a healthy empty result. `Mutation.ClientLifecycle.afterWrite` runs only after the native journal commit; a failed projection refresh is caught, logged, and published as a change so mounted queries re-run and the storage failure surfaces as a visible read/Atom error. It never rolls back the committed journal entry and never retries the mutation.

The protocol is deliberately not a cursor or a wall-clock cache:

- every apply reads and sorts the full durable journal;
- the event/key snapshot index skips unrelated events during conflict lookup; repeated conflicts on one hot key can remain quadratic;
- the applied progress set grows one durable row per applied entry, so the control read grows with the journal;
- reads still have to reconcile before they can serve the derived rows.

## 5. Composing an ordinary vertical

`BrowserReplica.persistent(definition, { name, descriptor, projection, handlers, compaction })` is the whole ordinary constructor. [`BrowserReplica.ts`](../src/replication/BrowserReplica.ts) binds the account owner to the descriptor's resource under `${name}-eventlog-identity:${userId}`, builds the projection service from the checked `ProjectionDatabase` and the descriptor's journal database/store ID, provides it to handlers, queries, and locals, installs the journal-first lifecycle, defaults `changes` to the projection's own stream, and defaults replay to nothing.

- `afterApply` is a no-op: it runs inside the native handler before the journal commit.
- `afterWrite` awaits the projection's refresh after the commit.
- Structured rows come from the durable projection, so a cold start replays nothing; a vertical opts into specific volatile tags explicitly.
- A projection failure cannot be a domain mutation rejection.

`BrowserReplica.persistentResource(boundOwner, definition, { name, projection, handlers, locals, lifecycle?, changes?, replay? })` is the same construction over an explicit `BoundOwner`. The character supplies its own bound owner (controlled identity/sync policy, cold document compaction), extra locals (the live Y.Doc and the directory cache mirror), a lifecycle that awaits materialization only for structured writes, and replay of only `CharacterDocumentUpdated.v1`. `locals` is always explicit there; pass `Layer.empty` when there is none. A custom lifecycle or change stream is a genuine extra concern, not a rejection path; the default lifecycle and the shipped character override catch the typed projection/cache failures after commit, and a custom override can still defect or interrupt like any Effect, so it owns that guarantee.

`persistent` returns `Layer.fresh(persistentResource(...))`: the feature subgraph — bound-owner derivation, projection service, lifecycle, locals, handlers — rebuilds per build, while the caller-provided `Owner` (and with it the account protocol) and the checked `ProjectionDatabase` remain memoized per account. That is why one module-level ordinary layer can serve two accounts in one registry without handing the first account's store, journal, or projection namespace to the second, and why an app never needs its own `Layer.fresh` wrapper.

`persistentResource` and `BrowserReplica.layer` deliberately do not freshen the whole bound-owner subgraph, because that would rebuild externally provided dependencies. A caller that reuses one bound-owner layer value across resources or accounts supplies its own freshness boundary or a layer per bound resource; the character family constructs a layer per character. The contract is native memo-map identity, not an automatic freshness guarantee for arbitrary layer constants. Two independent ordinary builds for the same account each build the feature's own services; the app root's registered graph stays the single canonical graph for that account, and externally provided account dependencies remain shared.

[`test/persistent/fixture.ts`](../test/persistent/fixture.ts) is the complete ordinary feature: model, EventRow, mutation, query, definition, descriptor, explicit table, `Projection.version`, `Projection.eventRow`, journal-only write handler, projection-read query handler, and the `BrowserReplica.persistent` composition. It imports no projection owner, materializer, runtime tag, control table, or journal binding, and it is not registered in `AppDatabase`/`AppReplicas` or served by the product. [`test/persistent/harness.ts`](../test/persistent/harness.ts) holds the separate test composition: the native schema for the note table plus controls, the fake IndexedDB seam, the owner, the replica build, and low-level row inspection. The split is bookkeeping rather than a line-count win, because the old fixture folded that schema, control, and typed-runtime code into the feature file.

[`test/persistent/vertical.test.ts`](../test/persistent/vertical.test.ts) drives the feature end to end: post-commit materialization, durable rows across reopen, recovery of cleared rows, explicit rebuild preserving the journal, a storage failure that never rejects the committed write, the committed change stream, and policy/server registration. [`test/persistent/capability.test.ts`](../test/persistent/capability.test.ts) covers the checked database; [`test/persistent/projection.test.ts`](../test/persistent/projection.test.ts) covers service identity, provider mismatch, and captured decoding services; [`test/browser-replica-persistent.test.ts`](../test/browser-replica-persistent.test.ts) covers both constructors: journal-first ordering, no materialization for a rejected mutation, lifecycle override, projection services visible to locals, the default change stream, an explicit replay override, typed capability and error channels, custom lifecycle `E`/`R` typing, one-memo-map account rebinding, a typed rejection, a mounted definition-bound command plus reactive query over the independent Note layer, and the locals/lifecycle surface of `persistentResource`. The default no-volatile-replay behaviour is asserted by the warm bookmark test in [`test/bookmarks-projection-integration.test.ts`](../test/bookmarks-projection-integration.test.ts), which boots with `no volatile replay` and hydrates only from the projection.

All three application verticals compose through one of those two constructors. The explicit `layerMemory` adapters still use `BrowserReplica.layer` with `replayAll`; they are test/oracle adapters and never a storage fallback.

## 6. Verticals

### Bookmarks

[`BookmarksReplica.ts`](../src/bookmarks/BookmarksReplica.ts) composes `BrowserReplica.persistent` with the feature declaration; [`BookmarkProjection.ts`](../src/bookmarks/BookmarkProjection.ts) is the table, `Projection.version`, and one `Projection.eventRow` call with the unchanged `BookmarkRow.v1` schema; [`BookmarkHandlers.ts`](../src/bookmarks/BookmarkHandlers.ts) keeps the native write handler journal-only and reads through the projection's apply-first `all`. A bookmark is one row keyed by target character ID under the account namespace. Bookmark authorization is ownership of the bookmark store, not access to the target character.

### Characters and outfits

[`CharacterProjection.ts`](../src/character/CharacterProjection.ts) supplies a custom `Projection.make` domain: character presence folds through a `modify` prepared operation so pre-base patches and removals keep their domain meaning, and outfits use the declared native `OutfitRow.keyOf` as the physical row key. The same file keeps presence as `base | patched | removed`: a set establishes a base, a patch never creates a base or resurrects a removal, and a later set in journal order is the only resurrection path. The persistent character read composes journal presence with the trusted directory seed; a journal base wins, a removal is final, and pre-base patches only dress the seed.

`Projection.make` owns only the namespaced read/write/clear half. Presence composition, composite outfit identity, the known-outfit set, Yjs document behavior, and per-tab semantics stay in the character files and are unchanged by the factory.

Only `WriteCharacter` and `WriteOutfit` await post-commit materialization. A text-only document update does not scan the structured journal on write. Document updates are replayed into the live Y.Doc through `persistentResource`. The Y.Doc, bridge diagnostics, and seed belong to the character replica scope; a projection rebuild leaves all of them in place.

### Preferences

[`PreferenceProjection.ts`](../src/preferences/PreferenceProjection.ts) delegates to `Projection.eventRow` and stores only explicit `UserPreferenceAssignment.v1` rows in `preference-resource`. The three defaults are never materialized: [`preferenceValuesOf`](../src/preferences/PreferenceProjection.ts) merges the current defaults under the persisted assignments on every read, so a later default change is not frozen into a row and an explicit assignment equal to today's default still persists. Native EventRow semantics are preserved: patch never creates, remove deletes, and a patch ordered after a remove does not resurrect. [`PreferencesServer.ts`](../src/preferences/PreferencesServer.ts) stays set-only and journal-only; the read query still returns the full boolean record.

### Directory cache

[`src/directory/Cache.ts`](../src/directory/Cache.ts) stores one typed singleton: the last accepted server snapshot, tagged overlays (`pending | awaitingCanonical | settled`), a monotonic counter, and the last applied snapshot ticket. It reads and writes through the same checked `ProjectionDatabase` capability with its own `DirectoryCacheVersion`, so the repository still uses the native query builder and opens no character journal. Every write runs in one read-write transaction that re-reads the durable model, so two tabs or a late snapshot cannot overwrite a peer's pending row with a stale copy. `beginSnapshot` and `commitSnapshot` order responses; an older response is ignored.

Membership and roles come only from an accepted complete snapshot. Overlays cover only IDs already in that snapshot and never add a member. A complete snapshot that omits a character is a revocation, not an unknown row; a filtered query is not membership evidence. Inactive rows are read from the table only. The directory path opens no character journal and activates no character replica; the active-character binding performs the one pending-scalar check and records the projected presence. A directory-only route mounts no character replica.

Refresh runs on open, manual refresh, reconnect, visible resume, and every 30 seconds while visible and online. Peer hints reload only the cache table. After a rare crash, inactive badges show the last-known snapshot/overlay until the character is opened or its rows are rebuilt. A `CacheInvalid` decode failure is blocking. Whole-database reset is a last resort: membership returns only after network refresh. There is no automatic cache delete or memory fallback.

## 7. App composition and registration

The app roots are explicit and vertical-agnostic:

- [`AppDatabase.ts`](../src/app/AppDatabase.ts) owns the native version, the physical schema, and the account database address.
- [`AppReplicas.ts`](../src/app/AppReplicas.ts) owns the browser-safe contract map `ApplicationReplicaContracts` and derives `ApplicationDefinition` from the declared mutations, rejecting duplicate event tags at module load. It contains no storage, transport, or policy.
- [`AppRuntime.ts`](../src/app/AppRuntime.ts) owns `AccountRuntime` (one protocol, projection owner, and directory cache service per server/account), the one checked `ProjectionDatabase` capability and owner layer per account, and the atom graph. `ReplicaAtom.register(definition, { key, layer, spaceId })` keeps one definition-bound graph per canonical account key, so a selector or command cannot build a second runtime for the same account/store. The React hooks in [`ReplicaReact.ts`](../src/replication/ReplicaReact.ts) consume only that narrowed surface.
- [`AppServer.ts`](../src/app/AppServer.ts) checks descriptor/definition agreement, binds the database to each feature policy, and installs the same options in `SyncServer.layer` and `ServerStore.layer`. `Server.ts` supplies storage and the WebSocket protocol.

[`ReplicaAtom`](../src/replication/ReplicaAtom.ts) is generic over any `BrowserReplica.Service` layer. `ReplicaAtom.make` builds one runtime for one bound store; `bind` narrows query and command operations to the definition; `register` composes a canonical-key family of bound graphs. The key codec decides identity, so structurally equal keys must encode to the same string; the layer must close its own requirements, and the registration leaks no ambient service. The app registers one entry per account-scoped vertical, exposes `replicaAtoms.bookmarks(account)` etc., and the family retention keeps the graph alive while a runtime is reachable. A query atom carries the query error; a command atom carries the mutation rejection and the native journal error (`EventJournal.EventJournalError`). A vertical's React hook uses only `useReplicaQuery`/`useReplicaCommand` and native EventRow payloads; it does not depend on whether the replica is persistent or an explicit memory adapter.

App-specific consumption lives under `src/app`: [`CharacterHooks.ts`](../src/app/CharacterHooks.ts), [`bookmarks/useBookmarks.ts`](../src/app/bookmarks/useBookmarks.ts), and [`bookmarks/BookmarksPanel.tsx`](../src/app/bookmarks/BookmarksPanel.tsx). Domain folders keep the definitions, handlers, projections, and replica composition. `CharacterRuntime` binds `CharacterDefinition` on the same graph and keeps its Yjs document, diagnostics, and directory binding as custom views beside the bound surface. The directory runtime's account parameter is the replication `ReplicaScope`, not an app-specific account key.

Authorization is one `ResourcePolicy` object: `exists`, `authorizeRead`, and `authorizeWrite` per resource. [`src/replication/server/ResourcePolicy.ts`](../src/replication/server/ResourcePolicy.ts) routes a store ID through the same parsed resource keys as the wire contract, and denies an unknown or ambiguous ID. Before a write policy runs, the descriptor's `validateEntry` checks the decoded event's primary key and resource membership. `AppServer` binds the account ownership policy to preferences and bookmarks and the character access policy to characters; [`SyncAuthorization.ts`](../src/server/SyncAuthorization.ts) turns a denial into the native authorization error and records a rejected write.

## 8. Cross-tab, offline, and resume

Cross-tab propagation reuses the existing channels:

- journal writes post a payload-free hint on `effect-eventlog-hints:<database>` after the durable commit;
- receivers reread the durable journal and apply missed entries serialized against the live handlers; a redundant hint is harmless, and a lost hint is corrected by any later hint or read because reads reconcile;
- resume signals are the existing `window` focus, `pageshow`, and visible `visibilitychange` events;
- directory peer hints reload the typed cache table only.

There is no new worker, channel, multiplexer, keyed observer, or owner state machine. A suspended tab rechecks durable state on resume. A hint during initial replay is handled by the consumer ordering in the replica's replay selection.

A local mutation's logical completion means its IndexedDB journal transaction completed; this is neither projection success nor server acknowledgement. Structured writes await projection materialization. A document-only write updates the in-memory Y.Doc and queues bridge persistence, which has a pending durability gap: bounded orderly shutdown flush is not an abrupt-termination guarantee. Explicit **Go offline** is a per-tab session-storage flag that pauses sync for that character; it never pauses browser networking, and it survives reloads of that tab. Pending uploads remain journal state and are counted through the existing remote checkpoint.

## 9. Failure and recovery contract

| Condition                                                                            | Behavior                                                         | Recovery                                                                    |
| ------------------------------------------------------------------------------------ | ---------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `VersionChange`                                                                      | Visible reload-required state; connection closed                 | Reload                                                                      |
| `VersionTooNew`                                                                      | Visible reload-required state; no downgrade or delete            | Update the app, then reload                                                 |
| `Blocked`                                                                            | Visible reload-required state; late open is closed               | Close competing tabs, then reload                                           |
| `Released` / `Failed`                                                                | Terminal session for this tab                                    | Reload                                                                      |
| `ProjectionRepairRequired` (`schema-version`, `progress-unknown`, `materialization`) | Read fails; nothing is repaired silently                         | Rebuild only that resource from the durable journal                         |
| `ProjectionRepairRequired` (`schema-newer`)                                          | Read fails; newer persisted state is never downgraded            | Update the app, then reload                                                 |
| `ProjectionDatabaseMismatch` (`missing-table`, `table-schema`)                       | Read/write fails before the callback; nothing written            | Fix the composition or apply the required physical migration                |
| `ProjectionProviderMismatch`                                                         | Read fails; the provider belongs to another definition           | Fix the composition                                                         |
| `ProjectionError` / other typed read fault                                           | Read fails; rows are not claimed stale                           | Reload, or explicitly rebuild that resource                                 |
| Defect, interruption, or mixed cause                                                 | Read fails; shown as unexpected, not classified as stale/storage | Reload                                                                      |
| Rebuild failure                                                                      | Visible rebuild error                                            | Retry reload/rebuild                                                        |
| Directory `CacheInvalid`                                                             | Blocking decode error                                            | Reload; whole database reset only as last resort, then refresh from network |
| `IdentityLockUnavailable`                                                            | Identity startup fails explicitly                                | Use a browser with Web Locks                                                |

Projection read queries declare the shared `ProjectionReadError` schema as their typed error channel; a failure is a typed `Fail` value, not a defect. The recovery UI uses one small app-level classifier that rejects defects, interruptions, and mixed causes as visible unexpected failures, extracts the typed failure with `Cause.findErrorOption`, and maps `SessionError` to reload (blocked, newer, released, failed), `schema-newer` to update/reload, other `ProjectionRepairRequired` reasons to resource rebuild, and `ProjectionError` or other typed read faults to neutral reload-or-rebuild guidance. A failed rebuild that discovers a reload-only cause takes precedence over the original classification. This is a local Effect contract, not a wire-serialization claim.

A resource rebuild is available through the bookmarks panel, the character recovery/debug UI, and the settings panel. It re-derives only that resource namespace and its progress, preserving:

- every journal entry and journal ID; pending uploads, remote checkpoints, offline markers, and identity stay in their existing storage;
- sibling resource rows, progress, and meta rows in the same account database;
- the live Yjs document, bridge state, and trusted bootstrap seed;
- directory cache and all unrelated account database stores.

Rebuild preserves journal entries and IDs, pending uploads, remote checkpoints, offline markers, identities, sibling projections, and the live Yjs document. Never delete journals or pending uploads as repair. Whole account-database reset is a last resort because its directory snapshot cannot be reconstructed offline.

## 10. Historical persistence costs (prior protocol measurement)

These numbers predate the current conflict index and schema evolution work. They measured the old protocol through the production bookmark projection, real Chromium IndexedDB, `makeAccountProjection`, the version 1 schema, and pre-refactor helpers `makeBookmarkProjection` and `makeProjectionRuntime`. They are historical evidence only, not current timings or a before/after comparison.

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

Historical result only: at 1000 entries the measured runtime read was about 112 ms.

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

Historical validation at `c9811ed`: `pnpm test` passed with 367 tests passed and 5 skipped; typecheck, gating lint, format check, build, and diff check passed. Current review-fix validation: `pnpm test` passed with 384 tests passed and 5 skipped (71 files passed, 3 skipped); typecheck, gating lint, format check, build, and diff check passed. The non-gating Effect lint exits 1 with 11 errors, 20 warnings, and 51 informational messages. Historical counts were 11/19/50, so warnings and messages are each one higher; no baseline rerun attributes those deltas. See [current verification](../notes/hardening-review-fixes.md) and [historical final validation](../notes/hardening-final-validation.md).

No browser E2E tests ran on this changeset. All three standalone Playwright engines fail before a blank page; Nitro-only development startup fails with `EMFILE` under tested Node 22/26 versions; production build/server startup works, but Chromium exits with `SIGTRAP` before tests. No release-readiness claim or browser matrix is verified. See [browser environment diagnosis](../notes/hardening-browser-environment.md).

The baseline at `b846a74` (PR 29) recorded 325 unit tests across 51 files, `format:check` clean across 196 files, the same typecheck/lint/build results, and 1 production offline shell plus 2 isolated pending-upload. Those numbers describe the pre-iteration tree.

This tree rewrites [`test/persistent/fixture.ts`](../test/persistent/fixture.ts) into an ordinary feature plus a separate [`test/persistent/harness.ts`](../test/persistent/harness.ts), rewrites [`test/persistent/vertical.test.ts`](../test/persistent/vertical.test.ts), adds [`test/persistent/capability.test.ts`](../test/persistent/capability.test.ts), [`test/persistent/projection.test.ts`](../test/persistent/projection.test.ts), and [`test/replica-atom-registration.test.ts`](../test/replica-atom-registration.test.ts), extends [`test/browser-replica-persistent.test.ts`](../test/browser-replica-persistent.test.ts) with one-memo-map-across-accounts, rejected-mutation, and locals/lifecycle coverage, and adds a same-registry two-account bookmarks/preferences test to [`test/account-runtime.test.ts`](../test/account-runtime.test.ts). One intermittent unit failure occurred before the fix in a cross-tab-hint assertion; a focused five-run pass, per-file pass, and full repass followed. The test body was unchanged, which is not proof of a pre-existing flake, so it is recorded as undiagnosed rather than baseline.

Coverage remains Chromium single-worker only: no Firefox, WebKit, private mode, storage eviction, power loss, or cross-browser guarantee. Fresh-open `VersionTooNew` and `Blocked` are owner-unit tests rather than actual-UI evidence, and the parallel auth/identity-lock flakes remain known and unproven. There is no CI. The measurement harness is external, not a repository script.
