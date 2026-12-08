# Character sync spike

This repo is a local-only demo of Effect v4's `effect/eventlog` as the sync layer of a multi-user character editor. Two people edit the same character, online or offline, and their edits merge. It is not configured or intended for deployment.

## How it works

Replicated edits are native events. The local EventLog applies and journals an event; sync sends the durable event to the server. Other replicas download events and apply them with native handlers.

```text
editor ─▶ native EventLog ─▶ IndexedDB journal (durable authority)
              │                      │
              │                      ├─▶ account projection (derived, rebuildable)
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

[`AppRuntime.ts`](src/app/AppRuntime.ts) shares one WebSocket protocol per active server/account runtime. Each character, preferences, and private bookmarks graph binds **one** store and projection; graphs share transport, not data. [`BrowserReplica.persistent`](src/replication/BrowserReplica.ts) composes a projection-backed vertical (typed runtime, journal-first lifecycle, default change stream and replay selection); [`BrowserReplica.layer`](src/replication/BrowserReplica.ts) remains the lower-level bound-graph seam. Internally, [`Replica.openLog`](src/replication/Replica.ts) resolves the address, initializes identity, installs native handlers, attaches journal hint consumers before the first journal read when the replica replays anything, replays only the event tags that replica requests, and starts sync and status observation. It is infrastructure, not the feature opening API. See [Persistent projections](docs/persistent-projections.md) for the full lifecycle.

[`ReplicaPlatform.ts`](src/replication/ReplicaPlatform.ts) defines the platform and address helpers; [`BrowserPlatform.ts`](src/app/BrowserPlatform.ts) supplies browser storage and transport. The account resolver scopes physical journal addresses and related remote-ID, offline, and hint keys by server and account. A physical address is not a native EventLog store ID. Browser identity startup requires Web Locks and fails explicitly when they are unavailable; there is no lockless identity path.

### Persistent projections

The persistent browser projection is the default for bookmarks, characters/outfits, preferences, and the directory cache. [`AccountProjection.ts`](src/replication/browser/AccountProjection.ts) lazily opens one account-scoped `account-projection` IndexedDB database as an explicit `ProjectionDatabase<Version>()` capability; [`AppDatabase.ts`](src/app/AppDatabase.ts) composes every resource table and the two control tables into one native version and creates each store and index in the initial migration. A resource declares only its own table and a narrow `projectionVersion`; derived rows are namespaced by resource and rebuilt from the durable journal by [`ProjectionMaterializer.ts`](src/replication/projection/ProjectionMaterializer.ts). An ordinary row projection is one explicit table plus `Projection.eventRow`; a custom row shape uses `Projection.make`, which keeps namespaced storage in the factory and the domain-specific reduce in the feature. The recipe below is the complete path.

A completed local write commits the journal first, then awaits materialization; a structured content read (bookmarks, characters, preferences) reconciles the journal before serving rows, while directory reads serve the cache table only. It does not wait for the network. Rebuilding a projection touches only that resource's derived rows and applied progress. It never deletes journal entries, pending uploads, remote checkpoints, markers, a sibling resource, or the live Yjs document. If derived storage fails, the UI shows an explicit reload/rebuild recovery path; it never reports a rolled-back journal commit or retries the mutation as a duplicate.

The in-memory adapters (`layerMemory`) stay explicit test/oracle adapters and are never selected as a storage fallback. This is a fresh local demo: there is no schema migration chain, old-format importer, or automatic derived-database repair. To reset derived state, delete only the browser's `account-projection` database and reload. Never delete `character-journal:*` databases or pending uploads.

### Server and authentication

[`src/server/Server.ts`](src/server/Server.ts) serves native unencrypted EventLog RPC over `/eventlog` and also serves HTTP routes. `SqlEventLogServerUnencrypted` stores accepted events in `effect_*` tables. Character and outfit handlers write their SQL projections in the same transaction as the event insert; Drizzle shares Effect's `SqliteClient`. Preferences and bookmarks are journal-only on the server.

A Better Auth session identifies the user. Each browser creates a key pair and registers it through `POST /identities`. Character owners and editors can write; viewers are read-only. Access lives in SQL, not events. Debug routes require a valid session, and `/dev/permissions` also requires the character's owner role.

The server uses `better-auth-effect`'s native `EffectSqlAdapter`; the browser uses the Better Auth client SDK for sign-in, session checks, and sign-out. Only the seeded demo accounts can sign in; there is no signup, password recovery, or dev-login bypass. Owners can grant, change, or revoke access for existing users. Access changes are server-enforced and are not queued offline.

Sessions last 30 days and are extended after a day by an auth request. Checks are request-driven, with no background or tab-focus polling. If the session expires, the cached account remains editable offline; reconnect and sign in again as the same account to resume sync. Explicit sign-out is online-only and gives pending edits up to two seconds to flush before it signs out on the server, even if flushing fails. It preserves journals and broadcasts sign-out to tabs in the same browser session.

The **Saved references** list stores target IDs only. If a target is missing or access is revoked, the UI hides its metadata but still allows removal. Bookmark authorization checks ownership of the bookmark store, not access to the target.

## Character directory

The authenticated `GET /directory` endpoint joins current access rows to the scalar SQL projection. A request without parameters returns `{ _tag: "Snapshot", userId, rows }`. A request with any query parameter returns `{ _tag: "Query", userId, rows }` and supports literal substring search across name/species, status and archive filters, and sorting by name/species/status (default name ascending). The UI filters loaded rows locally and stores search, filters, and sort in the URL. See [`Directory.ts`](src/directory/Directory.ts), [`query.ts`](src/server/directory/query.ts), and [`Http.ts`](src/server/Http.ts).

The last-known complete server snapshot is the membership and role authority. A typed `directory-cache` singleton stores that snapshot, local scalar overlays, and one snapshot counter. Inactive queries, filters, sorts, peer hints, and resume read only that cache table; they open no character journals and activate no character replicas. The cache is updated from accepted server snapshots, and local overlays are recorded only when a character is active, by projecting its durable character presence and an active-only pending-upload check. Overlays cover known snapshot IDs and never grant membership. A character omitted from a complete snapshot is hidden and the selected editor loses access; a filtered query is not membership evidence. Offline, the client knows only last-seen membership, so crash-remaining badges stay at their last-known values until the character is opened or its rows are rebuilt.

Cache decode errors surface as a blocking `CacheInvalid` state. Recovery is a reload plus manual deletion of the derived `account-projection` database, even while offline; there is no automatic network repair, auto-delete, or fallback to memory. Pending edits remain overlaid until acknowledged and refreshed from a canonical snapshot. See [`Client.ts`](src/directory/Client.ts), [`Cache.ts`](src/directory/Cache.ts), and [`Runtime.ts`](src/directory/Runtime.ts).

The directory refreshes on open, manual refresh, reconnect, visible tab resume, and every 30 seconds while visible and online. To try it, select a character, use **Go offline** in the sync status bar, edit a scalar field, then reconnect and refresh. **Go offline** pauses sync for that character, not browser networking. The directory **Refresh** button is disabled when the browser reports offline.

## Add a replicated vertical

Follow bookmarks when a feature has an independent access, journal, or lifecycle boundary. If the data belongs to a character, extend the character vertical instead. A new table alone is not a reason to create a replica.

```text
Definition ◀── Model, EventRow, event-backed Mutation, Query
    │
    ├── explicit IndexedDbTable + projectionVersion
    │       └── Projection.eventRow / Projection.make ─▶ ProjectionDomain
    ├── typed runtime service (makeProjectionRuntime)
    │       └── BrowserReplica.persistent ◀── typed handler layer
    └── AppReplicas · AppDatabase · AppRuntime · AppServer
            └── ReplicaAtom bound surface ─▶ React atoms and editor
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
  Projection["Projection.eventRow / make<br/>explicit table → domain"]
  Schema["AppDatabase<br/>native version + stores"]
  Contracts["AppReplicas<br/>feature definitions + descriptors"]
  Policy["ResourcePolicy<br/>store routing + validation"]
  Browser["BrowserReplica.persistent<br/>bound resource + runtime"]
  Replica["Replica<br/>journal, replay + sync lifecycle"]
  Atom["ReplicaAtom<br/>query + mutation atoms"]
  Store["ServerStore<br/>native handlers + authorization"]
  Server["SyncServer<br/>RPC server layer"]
  Native["Effect EventLog<br/>journal + replication"]

  Model --> Definition
  Mutation --> Definition
  Query --> Definition
  Mutation -->|"EventRow"| Projection
  Mutation -->|"native event group"| Descriptor
  Projection -->|"domain"| Browser
  Definition --> Browser
  Schema -->|"account projection owner"| Browser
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

Feature code supplies the model/EventRow/mutation/query, the explicit table, the domain, the typed runtime, the handlers, and the access policy. `AppReplicas` lists the contracts; `Definition.checkResourceEventContracts` checks that each descriptor's events match its definition; `ResourcePolicy` combines descriptor validation with feature authorization. `BrowserReplica.persistent` binds one resource and provides the runtime to its handlers, while `Replica` and the server-side `ServerStore` compose the native EventLog machinery on their respective sides.

### File set for one ordinary vertical

Bookmarks is the reference implementation:

```text
src/bookmarks/
├── Bookmarks.ts              # Model, EventRow, Mutation, Query, Definition, store, compaction
├── BookmarksDescriptor.ts    # descriptor: events + resource + optional validateEntry
├── BookmarkProjection.ts     # explicit IndexedDbTable + narrow projectionVersion
├── BookmarkMaterializer.ts   # Projection.eventRow domain + materializer
├── BookmarksRuntime.ts       # typed runtime service + makeProjectionRuntime
├── BookmarkHandlers.ts       # typed handler layer (persistent and memory adapters)
├── BookmarksReplica.ts       # owner binding + replica composition
└── BookmarksServer.ts        # journal-only server mutation handler

src/app/bookmarks/
├── useBookmarks.ts           # bound query + command through AppRuntime
└── BookmarksPanel.tsx        # UI
```

[`test/persistent/fixture.ts`](test/persistent/fixture.ts) is the smallest complete example, including the app-independent native schema and owner used by its integration test.

### 1. Declare the feature

From [`src/bookmarks/Bookmarks.ts`](src/bookmarks/Bookmarks.ts). `Model.make` names the model and schemas; `EventRow` owns the native row encoding and conflict behavior. The list query reads projected bookmarks, not the event journal directly.

```ts
import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as Definition from "../replication/Definition.ts"
import * as Model from "../replication/Model.ts"
import * as Mutation from "../replication/Mutation.ts"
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
})

export const BookmarksDefinition = Definition.make({
  version: 1,
  models: [BookmarkModel],
  mutations: [WriteBookmark],
  queries: [ReadBookmarks],
})
```

Define store metadata with `ReplicaDescriptor.make`; [`BookmarksDescriptor.ts`](src/bookmarks/BookmarksDescriptor.ts) uses `BookmarkEvents = WriteBookmark.eventGroup`, `bookmarks:<userId>`, a non-empty account key, and a logical journal name. Native metadata supplies payload decoding and key derivation. If a domain needs extra membership checks, `validateEntry` takes `{ entry, event, resourceKey }`; see [`CharacterDescriptor.ts`](src/character/CharacterDescriptor.ts) for checking decoded outfit/character association. It does not duplicate payload codecs.

### 2. Declare the native table and the projection domain

Storage is explicit. Declare an `IndexedDbTable` whose key path is `["namespace", <key>]`, whose schema has a string `namespace` field, and which has a `byNamespace` index on that field. Both the namespace and key fields must be identity-encoded strings: `String`, a string `Literal`, a `TemplateLiteral`, or a union of those, with no transform, so the value written is the value looked up. A numeric or transformed key must be stored in an explicit string column; a custom domain maps its original numeric or composite event key to a string `rowKey`. Build the narrow version from it; `projectionVersion` adds the shared `projection-progress` and `projection-meta` tables. From [`BookmarkProjection.ts`](src/bookmarks/BookmarkProjection.ts):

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

export const BookmarkProjectionVersion = projectionVersion(
  BookmarkProjectionTable,
)
```

An ordinary EventRow whose single string key is also a stored field uses `Projection.eventRow`. Import the factory namespace and pass the native version value, its table, and the content schema version; there is no `<Version>` type currying. The table must be the exact value that version declares. From [`BookmarkMaterializer.ts`](src/bookmarks/BookmarkMaterializer.ts):

```ts
import * as Projection from "../replication/projection/Projection.ts"

export const BookmarkProjectionDomain = Projection.eventRow(BookmarkRow, {
  version: BookmarkProjectionVersion,
  table: BookmarkProjectionTable,
  schemaVersion: 1,
})
```

The factory owns relevance, key parsing, payload and conflict decoding, the native `EventRow` conflict resolver, and namespaced read/write/clear. It rejects a table without the namespaced key path or index, a reserved projection control table, a table the version does not declare (including a same-name lookalike), a row that declares `namespace`, a declared or composite key, a non-string key, or EventRow field names that do not match the table row. Those are `ProjectionConfigError`s at construction. A malformed stored key is an absent read and a delete no-op.

Use `Projection.make` for a custom domain. It takes the same `version`, `table`, and `schemaVersion` plus `isRelevant`, `keyOf`, and `prepare`; its row type is the native table's decoded row, so the domain cannot claim stripped or extra fields. Character presence/outfits is the custom example.

A payload decoder that needs services keeps those requirements on the generated domain. The materializer captures the domain environment once at construction, so applies and rebuilds are environment-free afterwards; the replica layer requires the services and callers supply them with `Layer.provide`.

The explicit table is the only native storage truth; neither factory entry point derives or rewrites it. `AppDatabase` composes every vertical's version into the physical schema; a domain never imports that composition.

### 3. Build the runtime and the typed handler layer

The runtime is one typed service over `makeProjectionRuntime`. `BrowserReplica.persistent` calls the vertical's `make({ account, owner, platform })`, where `owner` is the account's `ProjectionDatabase<Version>()` capability; the runtime uses its descriptor's journal database and returns `rebuild`, `all`, `persisted`, `changes`, and `afterWrite`. From [`BookmarksRuntime.ts`](src/bookmarks/BookmarksRuntime.ts):

```ts
export class BookmarkProjectionRuntime extends Context.Service<
  BookmarkProjectionRuntime,
  BookmarkProjectionRuntimeShape
>()("Bookmarks/ProjectionRuntime") {}

export const make = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof BookmarkProjectionVersion>
  readonly platform: ReplicaPlatform
}) =>
  makeProjectionRuntime({
    label: "bookmark",
    owner: options.owner,
    platform: options.platform,
    journalDatabase: BookmarksDescriptor.resource.journalDatabase(
      options.account,
    ),
    makeMaterializer: (journal) =>
      makeBookmarkProjection({
        account: options.account,
        owner: options.owner,
        journal,
      }),
  })
```

The materializer binds the domain to the account namespace and verifies that the parsed journal store ID matches the bound resource key before any row is written.

The handler layer is ordinary Effect. The native write handler stays journal-only: it validates the payload and resolves set/patch/remove without writing rows. The read handler uses the runtime. `.toLayer` accepts a handler or an Effect that builds one; construction errors and requirements stay in the Layer's `E`/`R`. From [`BookmarkHandlers.ts`](src/bookmarks/BookmarkHandlers.ts):

```ts
export const persistentLayer = Layer.merge(
  WriteBookmark.toLayer(RowProjection.journalOnlyHandler(BookmarkRow)),
  ReadBookmarks.toLayer(
    Effect.map(
      BookmarkProjectionRuntime,
      (runtime) => () =>
        runtime.all.pipe(Effect.orDie, Effect.map(toBookmarks)),
    ),
  ),
)
```

`runtime.all` applies any missing journal entries before reading persisted rows, so a query never serves stale rows. A query without an error channel turns a projection storage failure into a defect carrying the explicit `ProjectionError`, so the Atom shows a visible failure instead of empty healthy data. An explicit memory adapter can still implement the same declarations with the keyed in-memory projection; it is a test/oracle adapter, never a storage fallback.

### 4. Compose the replica with BrowserReplica.persistent

`BrowserReplica.persistent` reads the account's `ProjectionDatabase<Version>()`, calls the runtime's `make`, provides the resulting service to handlers, queries, and locals, installs the journal-first lifecycle, and defaults `changes` to the runtime stream and replay to nothing. `locals` is always explicit; pass `Layer.empty` when the vertical has none. The caller supplies the runtime service and its `make`:

```ts
BrowserReplica.persistent(
  BrowserReplica.accountResource(ownerLayer, {
    name: "bookmarks",
    resource: BookmarksDescriptor.resource,
    compaction: BookmarkCompaction,
  }),
  {
    name: "bookmarks",
    definition: BookmarksDefinition,
    runtime: {
      service: BookmarksRuntime.BookmarkProjectionRuntime,
      make: BookmarksRuntime.make,
    },
    handlers: BookmarkHandlers.persistentLayer,
    locals: Layer.empty,
  },
)
```

`afterApply` runs inside the native handler before the journal commit, so the default is a no-op; `afterWrite` runs after the commit and awaits `runtime.afterWrite`. A failed materialization cannot reject the committed mutation. A vertical with an extra local concern supplies the `locals` layer and may override `lifecycle` or `changes`; [`CharacterReplica.ts`](src/character/CharacterReplica.ts) does both for the live Y.Doc and directory cache hook, and its `make` closes over the character ID. A projection-backed vertical should not replay structured entries into memory; only genuinely volatile tags are replayed.

All three application verticals use this constructor. The explicit `layerMemory` adapters use `BrowserReplica.layer` with `replayAll` and remain test/oracle adapters, never a fallback. The test fixture is an independent composition with its own owner, schema, and policy; it demonstrates the generic core without being registered in the real app schema, inventory, or server. The default lifecycle and the shipped character override catch the typed projection/cache failures after commit; a custom override can still defect or interrupt like any Effect.

### 5. Consume the generic ReplicaAtom surface

[`AppRuntime.ts`](src/app/AppRuntime.ts) registers one graph per account with `accountReplica({ layer, spaceId, definition })`. The factory keeps a stable `ReplicaAtom` graph and a definition-scoped bound surface, so a selector or command cannot build a second runtime for the same account/store:

```ts
const preferences = accountReplica({
  layer: (rawKey) =>
    PreferencesReplica.layer(browserOwner(rawKey)).pipe(
      Layer.provide(preferenceProjection(rawKey)),
    ),
  spaceId: (account) => preferenceStoreIdFor(account.userId),
  definition: PreferencesDefinition,
})
```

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

- [`AppDatabase.ts`](src/app/AppDatabase.ts): add the table to `AppProjectionVersion` and create its object store and index in `AppProjectionSchema`. IndexedDB creates nothing unless the initial migration lists it.
- [`AppReplicas.ts`](src/app/AppReplicas.ts): add the `{ definition, descriptor }` pair to `ApplicationReplicaContracts`. `ApplicationDefinition` derives the mutation inventory and rejects duplicate event tags at module load.
- [`AppRuntime.ts`](src/app/AppRuntime.ts): provide the account `ProjectionDatabase<Version>()` capability to the replica layer, add the `accountReplica` entry, and expose any rebuild action the UI needs.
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
  journalOnlyHandler(BookmarkRow),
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

Use focused Vitest integration tests with native EventLog and native IndexedDB: writes/readback, projected rows, rebuild preservation, resource/key validation, and server read/write authorization. [`test/persistent/vertical.test.ts`](test/persistent/vertical.test.ts) is the end-to-end ordinary vertical; [`test/event-row-projection.test.ts`](test/event-row-projection.test.ts) covers both factory entry points; [`test/browser-replica-persistent.test.ts`](test/browser-replica-persistent.test.ts) covers the constructor; [`test/bookmarks-projection-integration.test.ts`](test/bookmarks-projection-integration.test.ts), [`test/bookmarks-server.test.ts`](test/bookmarks-server.test.ts), [`test/character-materializer.test.ts`](test/character-materializer.test.ts), and [`test/preference-materializer.test.ts`](test/preference-materializer.test.ts) cover the app verticals. Playwright exercises independent browser contexts in [`e2e/bookmarks-persistent.spec.ts`](e2e/bookmarks-persistent.spec.ts), [`e2e/character-persistent.spec.ts`](e2e/character-persistent.spec.ts), and [`e2e/directory-persistent.spec.ts`](e2e/directory-persistent.spec.ts).

### Extend the character vertical instead

For a scalar, add the field to `Character` in [`Character.ts`](src/character/Character.ts), seed it as needed, and update consumers. For a child model, follow `OutfitRow`: its composite key `{ characterId, id }` makes character association part of row identity. Declare the native row and mutation, add any queries, include the row in native compaction, and extend the feature descriptor's membership check. [`CharacterHandlers.ts`](src/character/CharacterHandlers.ts) implements typed scalar/outfit reads and native mutation handlers. [`CharacterMaterializer.ts`](src/character/CharacterMaterializer.ts) derives one presence row plus outfit rows per character namespace through a custom `Projection.make` domain; the factory owns namespaced storage, while presence reduction and outfit keys stay feature code. [`CharacterRuntime.ts`](src/character/CharacterRuntime.ts) binds `CharacterDefinition` on its `ReplicaAtom` graph and exposes `character`, `outfits`, and the keyed `outfit(id)` query plus `writeCharacter` and `writeOutfit` mutation Atoms through that bound surface; the Yjs document, diagnostics, and directory binding remain custom views beside it. [`src/app/CharacterHooks.ts`](src/app/CharacterHooks.ts) owns the character-specific React hooks. [`CharacterEditor.tsx`](src/editor/CharacterEditor.tsx) sends `CharacterRow` and `OutfitRow` payloads. If a SQL projection enumerates columns, update its `SqlSchema` handler, Drizzle schema, and migration too.

The live Y.Doc, bridge diagnostics, and one-time trusted bootstrap are local to the character runtime, not replicated model queries or generic writes. Structured character/outfit rows are derived from the journal into the shared account projection; only document updates are replayed into the live Y.Doc. The scalar handler enters replay serialization before taking the initialization permit. Only the trusted directory binding can bootstrap an uninitialized projection from a known snapshot or durable local overlay; a journal base wins over the seed and a journal removal always rejects it, while a patch-only journal composes over the seed. A replayed removal is not permission to seed stale data. Directory scalar commit observation runs only after a successful durable native write. Presence composition, composite outfit identity, the known-outfit set, and per-tab document behavior stay unchanged by the projection factory.

`YjsEventLogBridge.ts` records local Yjs updates and ignores updates applied from the log; `textareaBinding.ts` translates textarea input and preserves the caret on remote edits. The bridge retries typed storage failures in order with capped backoff (maximum delay 10 seconds); defects terminate observably. Shutdown gives interruption and flush a total two-second deadline with an interruptible writer. Forced closure before persistence can lose queued work; uncancellable writes cannot be hard-bounded.

## Known limitations and production hardening

- **Rejected writes:** a refused upload stays applied locally and pending; it may block later writes in that store. There is no rollback or rebase.
- **Read and rebuild cost:** every apply re-reads and sorts the full durable journal, reads the full applied-ID progress set, and resolves conflicts against the full journal; cold apply and rebuild are therefore quadratic in journal size in the worst case. A doc-only character also re-reads and sorts the full journal for each replay hint. The status indicator still polls the full journal once per second. Native row compaction shapes remote delivery and cold replay, but does not prune stored history, shrink the progress set, or reduce these reads. An earlier native-Chromium probe measured roughly 112 ms for a warm apply-first read at 1000 entries, so this is not an instant cache.
- **Freshness:** connection and pending status are diagnostic, not a guarantee of pull freshness. Cross-tab hints trigger durable journal rereads rather than sharing live in-memory state; missed hints recover on a later hint, wake, or read.
- **Compatibility:** versioned event tags do not imply upcasting, old-client support, migration of existing local journals, or migration of an older derived projection database. The account projection is a fresh version 1 schema; reset it manually during development.
- **Native boundaries:** `effect/eventlog` is unstable. The pinned native decoder aliases erase types during heterogeneous lookup, so the checked descriptor keeps localized assertions. Authorization SQL/codec infrastructure failures become defects, not permission denials.
- **Projection factory scope:** `Projection.eventRow` covers a single string key; a declared/composite key or a row reduction over current state needs `Projection.make`. The table must be the exact value its native version declares, and the domain row is that table's decoded row, so a custom domain cannot claim stripped or extra fields. A payload decoder that needs services is supported by supplying that service in the replica layer. One replica still binds one resource.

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

The final verification recorded 325 unit tests across 51 files (repeated after formatting), typecheck exit 0, `pnpm lint` exits 0 with warning classes remaining, `pnpm format:check` clean across 196 files, `git diff --check` clean, and build success. Native Chromium single-worker development run: 57 passed plus 1 production-only skip, 0 failed, 0 retries; production offline shell: 1 passed; isolated pending-upload: 2 passed. Test fixtures used temporary SQLite files only; no real database was reset. These are Chromium-only single-worker results with no Firefox, WebKit, private-mode, storage-eviction, or power-loss guarantee. The non-gating `pnpm lint:effect` audit retains exactly the baseline 11 intentional test errors in the same five files (18 warnings, 48 advisory messages now versus 44 before) and exits 1 at baseline too; there are no new errors or warnings in the new persistent-constructor test and no new production diagnostics. The four added advisories are schema messages. Historical measurements were not re-run. There is no CI; the performance probe is external.

## Layout

```text
src/app/          AppDatabase, AppReplicas, AppRuntime, AppServer, BrowserPlatform, CharacterHooks, bookmarks/ consumption + UI
src/character/    character/outfit definitions, handlers, materializer, projection runtime, replica, Yjs bridge
src/bookmarks/    private bookmark definition, table/domain, handlers, replica
src/preferences/  preference definition, table/domain, handlers, replica, descriptor
src/replication/  operation definitions, projection/browser/server modules, atoms and React hooks, replay and status
src/directory/    directory snapshot, durable cache, read-only projection, access binding
src/server/       authorization, HTTP, SQLite
src/editor/       editor, sync status, debug UI
docs/             persistent-projection architecture and limits
test/             Vitest integration and property tests (test/persistent/ holds the ordinary fixture)
e2e/              Playwright tests
```
