# Character sync spike

This repo is a local-only demo of Effect v4's `effect/eventlog` as the sync layer of a multi-user character editor. Two people edit the same character, online or offline, and their edits merge. It is not configured or intended for deployment.

## How it works

Replicated edits are native events. The local EventLog applies and journals an event; sync sends the durable event to the server. Other replicas download events and apply them with native handlers.

```text
editor ─▶ native EventLog ─▶ IndexedDB journal (durable authority)
              │                      │
               │                      ├─▶ account projection (resource rows rebuildable; directory snapshot server-derived)
              │                      │   bookmarks · character/outfit · preferences · directory cache
              │                      └─ upload when online
              ▼
other replicas ◀─ download ◀─ server authorization ─▶ one SQLite transaction
                                                     (event log + character/outfit SQL rows)
```

| When you need...                       | Use...                              | Merge rule                  |
| -------------------------------------- | ----------------------------------- | --------------------------- |
| A scalar field (name, status, flags)   | an `EventRow` field                 | Last writer wins, per field |
| Free text two people type into at once | a `Y.Text` in the character's Y.Doc | Yjs CRDT merge              |

Scalars live in `CharacterRow.v1` events. Text edits are binary Yjs updates inside `CharacterDocumentUpdated.v1` events. Both are defined in [`src/character/Character.ts`](src/character/Character.ts). Structured rows are materialized from the durable journal into one browser-local account projection; the live Yjs document is per-tab memory rebuilt from document events, not a persisted projection.

### Browser lifecycle

[`AppRuntime.ts`](src/app/AppRuntime.ts) shares one WebSocket protocol per active server/account runtime. Each character, preferences, and private bookmarks graph binds **one** store and projection; graphs share transport, not data. [`BrowserReplica.persistent`](src/replication/BrowserReplica.ts) composes a projection-backed vertical from its definition, descriptor, projection, handlers, and compaction: one account binding, the journal-first lifecycle, and the default change stream and replay selection. [`BrowserReplica.layer`](src/replication/BrowserReplica.ts) remains the lower-level bound-graph seam. Internally, [`Replica.openLog`](src/replication/Replica.ts) resolves the address, initializes identity, installs native handlers, attaches journal hint consumers before the first journal read when the replica replays anything, replays only the event tags that replica requests, and starts sync and status observation. It is infrastructure, not the feature opening API. See [Persistent projections](docs/persistent-projections.md) for the full lifecycle.

[`ReplicaPlatform.ts`](src/replication/ReplicaPlatform.ts) defines the platform and address helpers; [`BrowserPlatform.ts`](src/app/BrowserPlatform.ts) supplies browser storage and transport. The account resolver scopes physical journal addresses and related remote-ID, offline, and hint keys by server and account. A physical address is not a native EventLog store ID. Browser identity startup requires Web Locks and fails explicitly when they are unavailable; there is no lockless identity path.

### Persistent projections

The persistent browser projection is the default for bookmarks, characters/outfits, preferences, and the directory cache. [`AccountProjection.ts`](src/replication/browser/AccountProjection.ts) lazily opens one account-scoped `account-projection` IndexedDB database as one non-version-parameterized `ProjectionDatabase` capability. Each projection calls `use(version)` and the acquired database must declare the exact requested tables before a query builder is handed out; a missing or same-name different-schema table fails visibly before any write. [`AppDatabase.ts`](src/app/AppDatabase.ts) composes resource and control tables into one physical database schema with append-only migrations. A resource declares only its own table and `Projection.version(table)`; derived rows are namespaced by resource and rebuilt from the durable journal by [`ProjectionMaterializer.ts`](src/replication/projection/ProjectionMaterializer.ts). An ordinary row projection is one explicit table plus `Projection.eventRow`; a custom row shape uses `Projection.make`, which keeps namespaced storage in the factory and the domain-specific reduce in the feature. The recipe below is the complete path.

A completed local write commits the journal first, then awaits materialization; ordinary apply-first projection queries reconcile before serving rows, while persisted reads skip apply and require complete compatible metadata. They represent the last materialized view, not remote/current freshness; failed or interrupted initial materialization cannot appear as healthy empty data. The first successful apply, even over an empty journal, atomically writes existing metadata at revision 1 and notifies readiness once; a warm no-op does neither. It does not wait for the network. Rebuilding a projection touches only that resource's derived rows and applied progress. It never deletes journal entries, pending uploads, remote checkpoints, markers, a sibling resource, or the live Yjs document. If derived storage fails, the UI shows an explicit reload/rebuild recovery path; it never reports a rolled-back journal commit or retries the mutation as a duplicate.

The in-memory adapters (`layerMemory`) stay explicit test/oracle adapters and are never selected as a storage fallback. Physical IndexedDB schema changes use append-only migrations; incompatible resource semantics bump that resource's semantic version and rebuild only its projection. Older app tabs must reload to use the upgraded database; a newer database is never downgraded or deleted automatically. Physical V1-to-V2 upgrades are one-way: old binaries cannot reopen V2 data, and a Git revert alone cannot restore compatibility. Per-resource rebuild is the normal recovery path. The directory cache contains the last server-derived membership snapshot and cannot be reconstructed from EventLog; resetting the whole account database is a last resort and loses that snapshot until network refresh. Never delete journals, pending uploads, identities, or checkpoints as an offline repair.

### Server and authentication

[`src/server/Server.ts`](src/server/Server.ts) serves native unencrypted EventLog RPC over `/eventlog` and also serves HTTP routes. `SqlEventLogServerUnencrypted` stores accepted events in `effect_*` tables. Character and outfit handlers write their SQL projections in the same transaction as the event insert; Drizzle shares Effect's `SqliteClient`. Preferences and bookmarks are journal-only on the server.

A Better Auth session identifies the user. Each browser creates a key pair and registers it through `POST /identities`. Character owners and editors can write; viewers are read-only. Access lives in SQL, not events. Debug routes require a valid session, and `/dev/permissions` also requires the character's owner role.

The server uses `better-auth-effect`'s native `EffectSqlAdapter`; the browser uses the Better Auth client SDK for sign-in, session checks, and sign-out. Only the seeded demo accounts can sign in; there is no signup, password recovery, or dev-login bypass. Owners can grant, change, or revoke access for existing users. Access changes are server-enforced and are not queued offline.

Sessions last 30 days and are extended after a day by an auth request. Checks are request-driven, with no background or tab-focus polling. If the session expires, the cached account remains editable offline; reconnect and sign in again as the same account to resume sync. Explicit sign-out is online-only and gives pending edits up to two seconds to flush before it signs out on the server, even if flushing fails. It preserves journals and broadcasts sign-out to tabs in the same browser session.

The **Saved references** list stores target IDs only. If a target is missing or access is revoked, the UI hides its metadata but still allows removal. Bookmark authorization checks ownership of the bookmark store, not access to the target.

## Character directory

The authenticated `GET /directory` endpoint joins current access rows to the scalar SQL projection. A request without parameters returns `{ _tag: "Snapshot", userId, rows }`. A request with any query parameter returns `{ _tag: "Query", userId, rows }` and supports literal substring search across name/species, status and archive filters, and sorting by name/species/status (default name ascending). The UI filters loaded rows locally and stores search, filters, and sort in the URL. See [`Directory.ts`](src/directory/Directory.ts), [`query.ts`](src/server/directory/query.ts), and [`Http.ts`](src/server/Http.ts).

The last-known complete server snapshot is the membership and role authority. A typed `directory-cache` singleton stores that snapshot, local scalar overlays, and one snapshot counter. Inactive queries, filters, sorts, peer hints, and resume read only that cache table; they open no character journals and activate no character replicas. The cache is updated from accepted server snapshots, and local overlays are recorded only when a character is active, by projecting its durable character presence and an active-only pending-upload check. Overlays cover known snapshot IDs and never grant membership. A character omitted from a complete snapshot is hidden and the selected editor loses access; a filtered query is not membership evidence. Offline, the client knows only last-seen membership, so crash-remaining badges stay at their last-known values until the character is opened or its rows are rebuilt.

Cache decode errors surface as a blocking `CacheInvalid` state. Prefer reload and resource rebuild where applicable. Resetting the whole `account-projection` database is a last resort: the directory cache holds server-derived membership not reconstructible from EventLog and returns only after network refresh. There is no automatic delete or fallback to memory. Pending edits remain overlaid until acknowledged and refreshed from a canonical snapshot. See [`Client.ts`](src/directory/Client.ts), [`Cache.ts`](src/directory/Cache.ts), and [`Runtime.ts`](src/directory/Runtime.ts).

The directory refreshes on open, manual refresh, reconnect, visible tab resume, and every 30 seconds while visible and online. To try it, select a character, use **Go offline** in the sync status bar, edit a scalar field, then reconnect and refresh. **Go offline** pauses sync for that character, not browser networking. The directory **Refresh** button is disabled when the browser reports offline.

## Add a replicated vertical

Follow bookmarks when a feature has an independent access, journal, or lifecycle boundary. If the data belongs to a character, extend the character vertical instead. A new table alone is not a reason to create a replica.

```text
Definition ◀── Model, EventRow, event-backed Mutation, Query
    │
    ├── explicit IndexedDbTable + Projection.version
    │       └── Projection.eventRow / Projection.make ─▶ ProjectionDefinition
    ├── ordinary handler layer ─▶ journalOnlyHandler + projection.all
    └── BrowserReplica.persistent(Definition, options)
            └── AppReplicas · AppDatabase · AppRuntime (ReplicaAtom.register) · AppServer
```

The replication core is domain-free: `src/replication` imports no feature and no app module, enforced by a TypeScript source-closure check in [`test/replication-import-boundary.test.ts`](test/replication-import-boundary.test.ts) (literal dynamic and type-only forms included; a computed runtime import expression is outside what a static check can prove). A new ordinary vertical adds feature files, one table to the app schema, one replica entry, and one server policy/handler registration; it needs no changes inside `src/replication`.

This API follows the composition shape of `effect-local` at `4ad70672`, not its engine. `Mutation.make(name, { version, event })` wraps a native event to keep its wire tag, payload, key, success, and error semantics. The app supplies native journaling and protocol through a browser owner, not browser SQL. Each graph targets one bound resource, even when several share account transport. There is no SQL-backed optimistic mutation or rebase engine, and this API does not promise schema evolution, encrypted sync, or ephemeral replicas.

### Replication module relationships

The arrows show what is supplied to or composed into another module, not a sequence of network calls. These modules live in [`src/replication`](src/replication), except the app inventory and schema roots.

```mermaid
flowchart TD
  Model["Model<br/>schema + identity"]
  Mutation["Mutation<br/>native event + write handler"]
  Query["Query<br/>read operation"]
  Definition["Definition<br/>models + mutations + queries"]
  Descriptor["ReplicaDescriptor<br/>event decoding + resource metadata"]
  Projection["Projection.eventRow / make<br/>explicit table → definition"]
  Schema["AppDatabase<br/>native version + stores"]
  Contracts["AppReplicas<br/>feature definitions + descriptors"]
  Policy["ResourcePolicy<br/>store routing + validation"]
  Browser["BrowserReplica.persistent<br/>bound resource + projection"]
  Replica["Replica<br/>journal, replay + sync lifecycle"]
  Atom["ReplicaAtom<br/>registered query + command atoms"]
  Store["ServerStore<br/>native handlers + authorization"]
  Server["SyncServer<br/>RPC server layer"]
  Native["Effect EventLog<br/>journal + replication"]

  Model --> Definition
  Mutation --> Definition
  Query --> Definition
  Mutation -->|"EventRow"| Projection
  Mutation -->|"native event group"| Descriptor
  Projection -->|"definition"| Browser
  Definition --> Browser
  Schema -->|"account database capability"| Browser
  Definition --> Contracts
  Descriptor --> Contracts
  Contracts --> Policy
  Contracts -->|"application mutations"| Store
  Policy -->|"authorization"| Store
  Browser --> Replica
  Browser --> Atom
  Replica --> Native
  Store --> Native
  Store --> Server
```

Feature code supplies the model/EventRow/mutation/query, the explicit table, the projection definition, the handlers, and the access policy. `AppReplicas` lists the contracts; `Definition.checkResourceEventContracts` checks that each descriptor's events match its definition; `ResourcePolicy` combines descriptor validation with feature authorization. `BrowserReplica.persistent` binds one resource and provides the projection service to its handlers, `ReplicaAtom.register` exposes that bound graph to React, and the server-side `ServerStore` composes the native EventLog machinery on its own side.

### File set for one ordinary vertical

Bookmarks is the reference implementation:

```text
src/bookmarks/
├── Bookmarks.ts              # Model, EventRow, Mutation, Query, Definition, store, compaction
├── BookmarksDescriptor.ts    # descriptor: events + resource + optional validateEntry
├── BookmarkProjection.ts     # IndexedDbTable + Projection.version + Projection.eventRow
├── BookmarkHandlers.ts       # journal-only write handler + projection-read query handler
├── BookmarksReplica.ts       # BrowserReplica.persistent composition + memory adapter
└── BookmarksServer.ts        # journal-only server mutation handler

src/app/bookmarks/
├── useBookmarks.ts           # bound query + command through AppRuntime
└── BookmarksPanel.tsx        # UI
```

[`test/persistent/fixture.ts`](test/persistent/fixture.ts) is the smallest complete feature; [`test/persistent/harness.ts`](test/persistent/harness.ts) holds its test-only native schema, owner, fake IndexedDB seam, and row inspection.

### 1. Declare the feature

From [`src/bookmarks/Bookmarks.ts`](src/bookmarks/Bookmarks.ts). `Model.make` names the model and schemas; `EventRow` owns the native row encoding and conflict behavior. The list query reads projected bookmarks, not the event journal directly.

```ts
import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as Definition from "../replication/Definition.ts"
import * as Model from "../replication/Model.ts"
import * as Mutation from "../replication/Mutation.ts"
import { ProjectionReadError } from "../replication/projection/ProjectionReadError.ts"
import * as Query from "../replication/Query.ts"

export const Bookmark = Schema.Struct({
  characterId: Schema.NonEmptyString,
  createdAt: Schema.Date,
})
export type Bookmark = typeof Bookmark.Type

const BookmarkModel = Model.make("Bookmark", {
  version: 1,
  key: Bookmark.fields.characterId,
  schema: Bookmark,
})

export const BookmarkRow = EventRow.make("BookmarkRow.v1", {
  key: "characterId",
  schema: BookmarkModel.schema,
})

export const WriteBookmark = Mutation.make(BookmarkRow.tag, {
  version: 1,
  event: BookmarkRow,
})

export const ReadBookmarks = Query.make("ReadBookmarks", {
  success: Schema.ReadonlyMap(Schema.String, BookmarkModel.schema),
  error: ProjectionReadError,
})

export const BookmarksDefinition = Definition.make({
  version: 1,
  models: [BookmarkModel],
  mutations: [WriteBookmark],
  queries: [ReadBookmarks],
})
```

Define store metadata with `ReplicaDescriptor.make`; [`BookmarksDescriptor.ts`](src/bookmarks/BookmarksDescriptor.ts) uses `BookmarkEvents = WriteBookmark.eventGroup`, `bookmarks:<userId>`, a non-empty account key, and a logical journal name. Native metadata supplies payload decoding and key derivation. If a domain needs extra membership checks, `validateEntry` takes `{ entry, event, resourceKey }`; see [`CharacterDescriptor.ts`](src/character/CharacterDescriptor.ts) for checking decoded outfit/character association. It does not duplicate payload codecs.

### 2. Declare the native table and the projection

Storage is explicit. Declare an `IndexedDbTable` whose key path is `["namespace", <key>]`, whose schema has a string `namespace` field, and which has a `byNamespace` index on that field. Both the namespace and key fields must be identity-encoded strings: `String`, a string `Literal`, a `TemplateLiteral`, or a union of those, with no transform, so the value written is the value looked up. A numeric or transformed key must be stored in an explicit string column; a custom domain maps its original numeric or composite event key to a string `rowKey`. Build the narrow version from the table; `Projection.version` adds the shared `projection-progress` and `projection-meta` tables. From [`BookmarkProjection.ts`](src/bookmarks/BookmarkProjection.ts):

```ts
export const BookmarkProjectionTable = IndexedDbTable.make({
  name: "bookmark-resource",
  schema: Schema.Struct({
    namespace: Schema.String,
    ...Bookmark.fields,
  }),
  keyPath: ["namespace", "characterId"],
  indexes: { byNamespace: "namespace" },
})

export const BookmarkProjectionVersion = Projection.version(
  BookmarkProjectionTable,
)
```

An ordinary EventRow whose single string key is also a stored field uses `Projection.eventRow`. Import the factory namespace and pass the native version value, its table, and the content schema version; there is no `<Version>` type currying. The table must be the exact value that version declares.

```ts
import * as Projection from "../replication/projection/Projection.ts"

export const BookmarkProjection = Projection.eventRow(BookmarkRow, {
  version: BookmarkProjectionVersion,
  table: BookmarkProjectionTable,
  schemaVersion: 1,
})
```

The factory owns relevance, key parsing, payload and conflict decoding, the native `EventRow` conflict resolver, and namespaced read/write/clear. It rejects a table without the namespaced key path or index, a reserved projection control table, a table the version does not declare (including a same-name lookalike), a row that declares `namespace`, a declared or composite key, a non-string key, or EventRow field names that do not match the table row. Those are `ProjectionConfigError`s at construction. A malformed stored key is an absent read and a delete no-op.

The returned `ProjectionDefinition` is the feature's read surface: `all` (apply-first), `persisted` (durable rows, no apply), `changes`, `rebuild`, and `get` (the validated runtime, for `afterWrite` or a custom local). Its service key is the native table literal and it captures a frozen contract, so a provider from a same-named table with a different definition is rejected as `ProjectionProviderMismatch`. The `service` field is `@internal` provisioning for the persistent constructor; feature handlers use the accessors, not the raw tag.

Use `Projection.make` for a custom domain. It takes the same `version`, `table`, and `schemaVersion` plus `isRelevant`, `keyOf`, and `prepare`; its row type is the native table's decoded row, so the domain cannot claim stripped or extra fields. Character presence/outfits in [`CharacterProjection.ts`](src/character/CharacterProjection.ts) is the custom example.

A payload decoder that needs services keeps those requirements on the projection definition. The materializer captures that environment once at construction, so applies and rebuilds are environment-free afterwards; the replica layer requires the services and callers supply them with `Layer.provide`.

The explicit table is the only native storage truth; neither factory entry point derives or rewrites it. `AppDatabase` composes every resource table into the physical schema; a domain never imports that composition.

### 3. Write the ordinary handler layer

The native write handler stays journal-only: `Mutation.journalOnlyHandler` validates the payload and resolves set/patch/remove without writing rows. The query handler reads through the projection service, which the persistent constructor provides. `.toLayer` accepts a handler or an Effect that builds one; construction errors and requirements stay in the Layer's `E`/`R`. From [`BookmarkHandlers.ts`](src/bookmarks/BookmarkHandlers.ts):

```ts
export const layer = Layer.merge(
  WriteBookmark.toLayer(Mutation.journalOnlyHandler(BookmarkRow)),
  ReadBookmarks.toLayer(
    Effect.map(
      BookmarkProjection.get,
      (projection) => () => projection.all.pipe(Effect.map(toBookmarks)),
    ),
  ),
)
```

`projection.all` applies any missing journal entries before reading persisted rows, so a query never serves stale rows. Projection read queries declare the shared `ProjectionReadError` schema as their typed error channel, so a storage, repair, or session failure stays a typed query failure rather than a defect and the Atom shows a visible failure instead of empty healthy data. The UI classifies those typed failures with `Cause.findErrorOption`; defects, interruptions, and mixed causes remain visible unexpected failures instead of being reclassified as storage or repair. This is a local Effect contract, not a wire-serialization claim. Handlers import no materializer, runtime module, or provisioning tag. An explicit memory adapter can still implement the same declarations with the keyed in-memory projection; it is a test/oracle adapter, never a storage fallback.

### 4. Compose the replica with BrowserReplica.persistent

`BrowserReplica.persistent(definition, { name, descriptor, projection, handlers, compaction })` derives the account binding, the projection service over the descriptor's journal database and store ID, the journal-first lifecycle, the change stream, and the replay default. From [`BookmarksReplica.ts`](src/bookmarks/BookmarksReplica.ts):

```ts
export const layer = BrowserReplica.persistent(BookmarksDefinition, {
  name: "bookmarks",
  descriptor: BookmarksDescriptor,
  projection: BookmarkProjection,
  handlers: BookmarkHandlers.layer,
  compaction: BookmarkCompaction,
})
```

`name` is also the exact identity key `${name}-eventlog-identity:${userId}`. The resulting layer requires the generic `BrowserReplica.Owner` and the one checked `ProjectionDatabase`, which the app root supplies once per account; the projection's decoding services and the handler/compaction channels pass through untouched.

`afterApply` runs inside the native handler before the journal commit, so the default is a no-op; `afterWrite` runs after the commit and awaits the projection refresh. A failed materialization cannot reject the committed mutation. A projection-backed vertical should not replay structured entries into memory; only genuinely volatile tags are replayed.

A specialized vertical uses `BrowserReplica.persistentResource(boundOwner, definition, { name, projection, handlers, locals, lifecycle?, changes?, replay? })`. [`CharacterReplica.ts`](src/character/CharacterReplica.ts) supplies its own bound owner for controlled identity/sync policy and cold document compaction, `locals` for the live Y.Doc and the directory cache mirror, a lifecycle that awaits materialization only for structured writes, and replay of only `CharacterDocumentUpdated.v1`. `locals` is always explicit there; pass `Layer.empty` when there is none.

`persistent` wraps its own subgraph in `Layer.fresh` before the provided dependencies are resolved: the feature's bound owner, projection service, lifecycle, locals, and handlers rebuild for each build, while the externally provided `BrowserReplica.Owner` (and with it the account protocol) and the checked `ProjectionDatabase` stay memoized per account. No app caller needs a `Layer.fresh` workaround. Two independent ordinary builds for the same account each build the feature's own services; the app registers one canonical graph per account with `ReplicaAtom.register`, so selectors and commands still share one runtime.

`persistentResource` and `BrowserReplica.layer` are the lower-level seam and do **not** freshen the whole bound-owner subgraph, because that would duplicate externally provided dependencies. A caller that reuses one bound-owner layer value across resources or accounts must add its own freshness boundary or construct a layer per bound resource; the character does the latter through its per-character graph family. That is native Layer memo-map semantics, not a promise that every raw layer constant is fresh for each provided input.

All three application verticals use one of those constructors. The explicit `layerMemory` adapters use `BrowserReplica.layer` with `replayAll` and remain test/oracle adapters, never a fallback. The test feature and its harness form an independent composition with their own owner, schema, and policy; it demonstrates the generic core without being registered in the real app schema, inventory, or server. The default lifecycle and the shipped character override catch the typed projection/cache failures after commit; a custom override can still defect or interrupt like any Effect.

### 5. Consume the generic ReplicaAtom surface

[`AppRuntime.ts`](src/app/AppRuntime.ts) registers one definition-bound graph per canonical account key with `ReplicaAtom.register(definition, { key, layer, spaceId })`. The key is a canonical codec: structurally equal keys must encode to the same string, because that string is the family key. The layer closes its own requirements — here the shared owner and checked capability — so nothing ambient leaks into the registration:

```ts
const preferences = ReplicaAtom.register(PreferencesDefinition, {
  key: AccountKeyJson,
  spaceId: (account) => preferenceStoreIdFor(account.userId),
  layer: (account) =>
    PreferencesReplica.layer.pipe(Layer.provide(accountDependencies(account))),
})
```

`at(key)` returns the stable `BoundGraph` for that key: one runtime, one query atom per operation and payload, and a command surface limited to the definition's declared mutations. The family keeps the graph alive while a selector or command reaches it, so separate views cannot build a second runtime for the same account/store.

Consumers use only the bound surface through the hooks in [`ReplicaReact.ts`](src/replication/ReplicaReact.ts). Bookmark consumption lives in [`src/app/bookmarks/useBookmarks.ts`](src/app/bookmarks/useBookmarks.ts) and the settings panel; character-specific hooks live in [`src/app/CharacterHooks.ts`](src/app/CharacterHooks.ts) because they read the app's character graph. From `useBookmarks.ts`:

```ts
export function useBookmarks(account: AccountKey) {
  const bound = replicaAtoms.bookmarks(account)
  const rows = useReplicaQuery({
    bound,
    query: ReadBookmarks,
    payload: undefined,
  })
  const [writeResult, write] = useReplicaCommand({
    bound,
    mutation: WriteBookmark,
  })
  const [rebuildResult, rebuild] = useAtom(
    replicaAtoms.bookmarkRebuild(account),
  )
  return { rows, writeResult, write, rebuildResult, rebuild }
}
```

The account graph family keeps a graph reachable while a view or command holds its runtime, even across collection of weakly cached values. Concurrent command invocations each pin that runtime through startup and their write. There is no copied writable query state or per-query forwarding fiber.

Components pass native EventRow payloads and render `AsyncResult` loading and failure separately from an empty list:

```tsx
const { rows, writeResult, write } = useBookmarks(account)
// After checking rows, pass these callbacks to the loaded view:
const setBookmark = (bookmark: Bookmark) =>
  write(BookmarkRow.set(bookmark).payload)
const removeBookmark = (id: string) => write(BookmarkRow.remove(id).payload)
```

### 6. Register the vertical explicitly

There is no second event-tag inventory and no replication change. Four files name the vertical:

- [`AppDatabase.ts`](src/app/AppDatabase.ts): add the table to `AppProjectionVersion` and add its object store/index through an append-only physical migration. IndexedDB creates nothing unless a migration lists it.
- [`AppReplicas.ts`](src/app/AppReplicas.ts): add the `{ definition, descriptor }` pair to `ApplicationReplicaContracts`. `ApplicationDefinition` derives the mutation inventory and rejects duplicate event tags at module load.
- [`AppRuntime.ts`](src/app/AppRuntime.ts): add the `ReplicaAtom.register` entry. The shared owner and checked capability layers already reach it through `accountDependencies`, and the UI rebuild action reads the projection's `rebuild`.
- [`AppServer.ts`](src/app/AppServer.ts): add the feature's `ResourcePolicy` to `makeResourcePolicy` and any compaction to the merged compaction layer; add the mutation handler layer to [`ServerHandlers.ts`](src/server/ServerHandlers.ts).

The table addition is two coordinated declarations:

```ts
export const AppProjectionVersion = IndexedDbVersion.make(
  BookmarkProjectionTable,
  ProjectionProgressTable,
  ProjectionMetaTable,
  CharacterProjectionTable,
  DirectoryCacheTable,
  PreferenceProjectionTable,
)

// AppProjectionSchema must also create the store and index explicitly:
// api.createObjectStore(BookmarkProjectionTable.tableName)
// api.createIndex(BookmarkProjectionTable.tableName, "byNamespace")
```

The replica and policy entries follow the bookmark shape:

```ts
export const ApplicationReplicaContracts = {
  character: {
    definition: CharacterDefinition,
    descriptor: CharacterDescriptor,
  },
  preferences: {
    definition: PreferencesDefinition,
    descriptor: PreferencesDescriptor,
  },
  bookmarks: {
    definition: BookmarksDefinition,
    descriptor: BookmarksDescriptor,
  },
} as const

const policy = makeResourcePolicy(ApplicationReplicaContracts, {
  character: bindPolicy(characterAuthorization),
  preferences: account,
  bookmarks: account,
})
```

A `ResourcePolicy` has `exists`, `authorizeRead`, and `authorizeWrite`. [`src/replication/server/ResourcePolicy.ts`](src/replication/server/ResourcePolicy.ts) parses the store ID through the same resource keys as the wire contract, denies unknown or ambiguous IDs, and validates each entry with the descriptor before the feature's write decision. Bookmark authorization checks ownership of the bookmark store, not access to the target character. Character authorization checks SQL access roles.

For bookmarks, [`BookmarksServer.ts`](src/bookmarks/BookmarksServer.ts) supplies the mutation handler with no SQL projection:

```ts
export const BookmarksServerHandlers = WriteBookmark.toLayer(
  Mutation.journalOnlyHandler(BookmarkRow),
)
```

`AppServer` then builds both server shapes:

```ts
SyncServer.layer(authenticatedEventLogRpcs, options).pipe(
  Layer.provide(storeMapping),
)
// and, for direct writes or in-process composition:
Layer.merge(ServerStore.layer(options), storeMapping)
```

Both use `.pipe(Layer.provide(ServerHandlers))`. Handler construction errors and unsupplied services remain in the native Layer's `E` and `R`. Provide handlers, schema codec services, and handler dependencies with `Layer.provide`, not a separate list of type requirements. Startup also checks descriptor/definition agreement and that every declared native event has a matching registered handler; routing fails closed. See [`test/replica-server.test.ts`](test/replica-server.test.ts) for serviceful decoding and handler provision.

[`Server.ts`](src/server/Server.ts) supplies storage and the native WebSocket RPC protocol:

```ts
const eventLogRpc = AppServer.layer.pipe(
  Layer.provide([
    EventLogStorage,
    SyncServer.layerProtocolWebSocket({ path: SYNC_PATH }).pipe(
      Layer.provide(RpcSerialization.layerSchemaBinary()),
    ),
  ]),
)
```

`HttpRouter.serve` composes that RPC Layer with HTTP, auth, and the database. [`src/server/main.ts`](src/server/main.ts) launches it with `Layer.launch(Server.layer({ filename, port, auth })).pipe(NodeRuntime.runMain)`.

### 7. Check the feature

Use focused Vitest integration tests with native EventLog and native IndexedDB: writes/readback, projected rows, rebuild preservation, resource/key validation, and server read/write authorization. [`test/persistent/fixture.ts`](test/persistent/fixture.ts) with [`test/persistent/harness.ts`](test/persistent/harness.ts) is the ordinary feature and its separate test composition; [`test/persistent/vertical.test.ts`](test/persistent/vertical.test.ts) is the end-to-end vertical; [`test/persistent/capability.test.ts`](test/persistent/capability.test.ts) covers the checked database; [`test/persistent/projection.test.ts`](test/persistent/projection.test.ts) covers service identity and provider mismatch; [`test/event-row-projection.test.ts`](test/event-row-projection.test.ts) covers both factory entry points; [`test/browser-replica-persistent.test.ts`](test/browser-replica-persistent.test.ts) covers both constructors; [`test/replica-atom-registration.test.ts`](test/replica-atom-registration.test.ts) covers `ReplicaAtom.register`; [`test/bookmarks-projection-integration.test.ts`](test/bookmarks-projection-integration.test.ts), [`test/bookmarks-server.test.ts`](test/bookmarks-server.test.ts), [`test/character-materializer.test.ts`](test/character-materializer.test.ts), and [`test/preference-materializer.test.ts`](test/preference-materializer.test.ts) cover the app verticals. Playwright exercises independent browser contexts in [`e2e/bookmarks-persistent.spec.ts`](e2e/bookmarks-persistent.spec.ts), [`e2e/character-persistent.spec.ts`](e2e/character-persistent.spec.ts), and [`e2e/directory-persistent.spec.ts`](e2e/directory-persistent.spec.ts).

### Extend the character vertical instead

For a scalar, add the field to `Character` in [`Character.ts`](src/character/Character.ts), seed it as needed, and update consumers. For a child model, follow `OutfitRow`: its composite key `{ characterId, id }` makes character association part of row identity. Declare the native row and mutation, add any queries, include the row in native compaction, and extend the feature descriptor's membership check. [`CharacterHandlers.ts`](src/character/CharacterHandlers.ts) implements typed scalar/outfit reads and native mutation handlers. [`CharacterProjection.ts`](src/character/CharacterProjection.ts) derives one presence row plus outfit rows per character namespace through a custom `Projection.make` domain; the factory owns namespaced storage, while presence reduction and outfit keys stay feature code. [`CharacterRuntime.ts`](src/character/CharacterRuntime.ts) binds `CharacterDefinition` on its `ReplicaAtom` graph and exposes `character`, `outfits`, and the keyed `outfit(id)` query plus `writeCharacter` and `writeOutfit` mutation Atoms through that bound surface; the Yjs document, diagnostics, and directory binding remain custom views beside it. [`src/app/CharacterHooks.ts`](src/app/CharacterHooks.ts) owns the character-specific React hooks. [`CharacterEditor.tsx`](src/editor/CharacterEditor.tsx) sends `CharacterRow` and `OutfitRow` payloads. If a SQL projection enumerates columns, update its `SqlSchema` handler, Drizzle schema, and migration too.

The live Y.Doc, bridge diagnostics, and one-time trusted bootstrap are local to the character runtime, not replicated model queries or generic writes. Structured character/outfit rows are derived from the journal into the shared account projection; only document updates are replayed into the live Y.Doc. The scalar handler enters replay serialization before taking the initialization permit. Only the trusted directory binding can bootstrap an uninitialized projection from a known snapshot or durable local overlay; a journal base wins over the seed and a journal removal always rejects it, while a patch-only journal composes over the seed. A replayed removal is not permission to seed stale data. Directory scalar commit observation runs only after a successful durable native write. Presence composition, composite outfit identity, the known-outfit set, and per-tab document behavior stay unchanged by the projection factory.

`YjsEventLogBridge.ts` records local Yjs updates and ignores updates applied from the log; `textareaBinding.ts` translates textarea input and preserves the caret on remote edits. The bridge retries typed storage failures in order with capped backoff (maximum delay 10 seconds); defects terminate observably. Shutdown gives interruption and flush a total two-second deadline with an interruptible writer. Forced closure before persistence can lose queued work; uncancellable writes cannot be hard-bounded.

## Known limitations and production hardening

- **Rejected writes:** a refused upload stays applied locally and pending; it may block later writes in that store. There is no rollback or rebase.
- **Read and rebuild cost:** each reconciliation still reads and sorts the full durable journal and reads the full applied-ID progress set; reads therefore retain full-history cost. A snapshot event/key conflict index avoids unrelated-event conflict scans while preserving native EventRow semantics; repeated same-key conflicts can still be quadratic. A doc-only character still rereads the journal for replay hints. Native row compaction shapes remote delivery and cold replay, but does not prune stored history or shrink progress. Current benchmark evidence is scoped in [materializer benchmark notes](notes/hardening-materializer-benchmarks.md); it is not an end-to-end before/after claim.
- **Freshness:** connection and pending status are diagnostic, not a guarantee of pull freshness. Cross-tab hints trigger durable journal rereads rather than sharing live in-memory state; missed hints recover on a later hint, wake, or read.
- **Compatibility:** versioned event tags do not imply upcasting or old-client support. Append a physical migration when adding stores/indexes or changing incompatible storage semantics; bump the affected resource semantic version to trigger its rebuild. Older tabs must reload. Do not downgrade/delete a newer account database.
- **Native boundaries:** `effect/eventlog` is unstable. The pinned native decoder aliases erase types during heterogeneous lookup, so the checked descriptor keeps localized assertions. Authorization SQL/codec infrastructure failures become defects, not permission denials.
- **Projection factory and database scope:** `Projection.eventRow` covers a single string key; a declared/composite key or a row reduction over current state needs `Projection.make`. The table must be the exact value its native version declares, the projection is identified by that table literal plus its row, and the domain row is that table's decoded row, so a custom domain cannot claim stripped or extra fields. A payload decoder that needs services is supported by supplying that service in the replica layer. One replica still binds one resource. The checked `ProjectionDatabase` proves the requested tables exist as the same declarations; it cannot know that the composition opened the correct account, and it is not authorization.
- **Layer scope:** `persistent` freshens only the feature subgraph, so the account owner, protocol, and projection database stay shared per account. `persistentResource` and `BrowserReplica.layer` follow native memo-map semantics; a caller that reuses one bound-owner layer across accounts must construct a per-account (or fresh) layer, and the app must register one canonical graph per account.

## Getting started

Requires Node 24+ and pnpm. Run locally; do not deploy this demo.

```sh
pnpm install
cp .env.example .env
set -a && . ./.env && set +a
pnpm db:reset   # fresh local database only: deletes data/server.db and sidecars, then migrates and seeds
pnpm dev        # keep this terminal's environment; app on :3000, sync server on :3001
```

These scripts do not load `.env` automatically. The example sets `BETTER_AUTH_SECRET` (at least 32 characters), `BETTER_AUTH_URL`, and comma-separated `BETTER_AUTH_TRUSTED_ORIGINS`. The example secret and the accounts below are public demo material. Use the reset command only when deleting the default local database is acceptable. It does not touch browser storage.

Open <http://localhost:3000>. Persistent browser projections are the default; there is no setting that switches the app to the in-memory adapter. On both seeded characters (`fox` and `wolf`), Alice is owner, Bob is editor, and Charlie is viewer.

| Account | Email                  | Password                  | Seeded role                |
| ------- | ---------------------- | ------------------------- | -------------------------- |
| Alice   | `alice@example.test`   | `Demo-only-password-123!` | Owner of `fox` and `wolf`  |
| Bob     | `bob@example.test`     | `Demo-only-password-123!` | Editor of `fox` and `wolf` |
| Charlie | `charlie@example.test` | `Demo-only-password-123!` | Viewer of `fox` and `wolf` |

Use two browser profiles or a normal and private window for independent storage and sessions. Sign in as Alice and Bob and open `fox`; use **Go offline** to pause sync in one tab. That toggle survives reloads of that tab. Scalar, outfit, preference, and bookmark edits remain visible across reloads and upload after reconnect. Bookmarks, characters, and preferences each offer a resource-only local rebuild when their derived rows are unreadable; use reload first when the error is a blocked or newer database. For a real offline reload of the app shell, use the production build (`pnpm build && PORT=3000 pnpm start`, plus `pnpm server`). The service worker only runs there.

## Database

Drizzle (`drizzle-orm`/`drizzle-kit` 1.0.0-rc.5, Effect SQLite binding) owns app tables. EventLog creates and owns `effect_*` tables, excluded by `drizzle.config.ts`. Browser projections live in the separate local `account-projection` IndexedDB database and are never server tables.

| When you need to...                          | Run...             |
| -------------------------------------------- | ------------------ |
| Start over                                   | `pnpm db:reset`    |
| Apply migrations                             | `pnpm db:migrate`  |
| Create a migration after editing `schema.ts` | `pnpm generate:db` |
| Seed users, characters, access               | `pnpm db:seed`     |
| Browse the tables                            | `pnpm db:studio`   |

### Application query convention

Use `Effect SqlSchema` for inputs and results of application SQL reads and writes. Build and execute Drizzle queries in the `execute` callback and use the cardinality helper (`findAll`, `findOneOption`, `findOne`, or `void`) for the result shape. Reuse an existing codec where it fits. An `execute` callback can run several statements in the same existing transaction. Exceptions are EventLog internals, Better Auth's native adapter, migrations, and seeds.

`SQLITE_FILE` and `PORT` override the database file and server port. With a custom `SQLITE_FILE`, create its parent directory and run `pnpm db:migrate && pnpm db:seed` against a fresh file. `pnpm db:reset` only deletes the default `data/server.db` and its sidecars.

## Tests

```sh
pnpm typecheck
NODE_OPTIONS=--expose-gc pnpm test
pnpm lint
pnpm format:check
pnpm build
pnpm exec playwright install chromium                   # once
pnpm test:e2e                                           # Playwright vs dev app
E2E_PROD=1 APP_PORT=3300 pnpm test:e2e offline-shell    # production offline reload
```

Historical validation at prior PR head `c9811ed`: `pnpm test` passed with 367 tests passed and 5 skipped. Current review-fix validation: `pnpm test` passed with 384 tests passed and 5 skipped (71 files passed, 3 skipped); typecheck, gating lint, format check, build, and diff check passed. Non-gating Effect lint exits 1 with 11 errors, 20 warnings, and 51 informational messages (historical counts 11/19/50; one warning and one message higher, not attributed without a baseline rerun). Browser E2E remains unverified: all installed engines fail before a page; production Chromium exits with `SIGTRAP` before tests. No release-readiness claim. See [current verification](notes/hardening-review-fixes.md), [historical final validation](notes/hardening-final-validation.md), and [the hardening report](PRODUCTION_HARDENING_REPORT.md).

## Layout

```text
src/app/          AppDatabase, AppReplicas, AppRuntime, AppServer, BrowserPlatform, CharacterHooks, bookmarks/ consumption + UI
src/character/    character/outfit definitions, handlers, projection, replica, Yjs bridge
src/bookmarks/    private bookmark definition, table/projection, handlers, replica
src/preferences/  preference definition, table/projection, handlers, replica, descriptor
src/replication/  operation definitions, projection/browser/server modules, atoms and React hooks, replay and status
src/directory/    directory snapshot, durable cache, read-only projection, access binding
src/server/       authorization, HTTP, SQLite
src/editor/       editor, sync status, debug UI
docs/             persistent-projection architecture and limits
test/             Vitest integration and property tests (test/persistent/ holds the ordinary fixture)
e2e/              Playwright tests
```
