# Character sync spike

This repo is a local-only demo of Effect v4's `effect/eventlog` as the sync layer of a multi-user character editor. Two people edit the same character, online or offline, and their edits merge. It is not configured or intended for deployment.

## How it works

Every edit is an **event**. The client writes the event locally first, then uploads it. Other clients download it and apply it with the same handler.

```
keystroke ─▶ EventLog.write ─▶ handler updates memory ─▶ IndexedDB journal
                                                              │ upload (when online)
                                                              ▼
other clients ◀─ download ◀─ sync server: authorize ─▶ one SQLite transaction
                                                       (event log + projection)
```

### Two kinds of replicated state

| When you need...                       | Use...                              | Merge rule                  |
| -------------------------------------- | ----------------------------------- | --------------------------- |
| A scalar field (name, status, flags)   | an `EventRow` field                 | Last writer wins, per field |
| Free text two people type into at once | a `Y.Text` in the character's Y.Doc | Yjs CRDT merge              |

Scalars live in `CharacterRow.v1` events. Text edits are binary Yjs updates inside `CharacterDocumentUpdated.v1` events. Both are defined in `src/character/Character.ts`.

### The client

`Replica.open` (`src/replication/Replica.ts`) owns the shared scoped lifecycle. A `ReplicaDefinition` (`src/replication/ReplicaDefinition.ts`) supplies a descriptor, resource/identity metadata, a feature-owned service/handler Layer, compaction and connection policy. The opener resolves browser-local addresses, loads identity, assembles the native EventLog and journal, serializes live handlers with replay, rebuilds feature projections from the journal, and starts the remote lifecycle and `SyncStatus`.

Character, preferences, and private bookmarks use the same definition-family activation in `src/sync/ReplicaRuntime.ts`. They keep separate EventGroups, native store IDs, identities, journals and domain state. The account runtime shares one WebSocket/protocol across its stores. Character-specific code retains its Yjs bridge and directory/access binding; preferences retains its setting API; bookmarks exposes `replicaAtoms.bookmarks.rows/set/remove`.

The browser journal is the durable client record. In-memory projections are reconstructed from it. A private, one-time-per-instance character bootstrap service records whether character state is still `uninitialized`, came from journal replay, or was seeded as trusted bootstrap data. Only the trusted directory adapter may seed the uninitialized projection from a durable pending overlay or known server snapshot; a replayed remove/empty state is not treated as permission to seed stale data. Directory cache state keeps canonical snapshot rows separate from local overlay provenance; the directory's read-only journal reader does not activate a replica.

The generic platform contract and address helpers live in `src/replication/ReplicaPlatform.ts`; browser storage and transport live in `src/sync/BrowserPlatform.ts`. `ReplicaRuntime` binds the account scope to the generic resolver, which scopes the physical journal database and related remote-ID, offline, discard, and hint keys by server and account. This physical address is not the native EventLog store ID. Character config and logical journal naming remain feature-owned in `src/sync/CharacterReplica.ts` and `src/character/CharacterDescriptor.ts`. Opening browser replicas requires Web Locks for safe identity initialization; unsupported browsers fail explicitly.

Discard scheduling accepts an already-resolved `ReplicaAddress` only: resolve the feature's logical journal name once using the existing account resolver, then pass that address to `BrowserPlatform.scheduleDiscard`. Do not pass scope/config or re-resolve it. Replica startup consumes the physical discard flag; directory journal reads use the read-only journal path and do not consume it.

The Yjs side is two small pieces:

- `YjsEventLogBridge.ts` turns each local Y transaction into one event. It ignores updates that came from the log, which prevents feedback loops.
- `textareaBinding.ts` turns textarea input into `Y.Text` inserts and deletes, and keeps the caret in place on remote edits.

The bridge retains queued updates until durable storage succeeds. Typed storage failures retry in order with capped exponential backoff (maximum delay 10 seconds); programmer defects terminate immediately and remain observable. Pending state is decremented only on durable success, and unsaved local state remains visible outside debug mode. Shutdown gives worker interruption and flush a total 2-second deadline, conditional on the supplied writer being interruptible (the app's EventLog writer is). An arbitrary uninterruptible Effect cannot be hard-bounded by structured scope, and forced tab/process closure before persistence may lose in-memory work. Tests cover recovery, permanent storage failure, close during a hung interruptible write, and defects; the exact retry-delay cap is source-checked, not deterministically timing-tested.

### The server

`src/server/Server.ts` runs Effect's `EventLogServerUnencrypted` over a WebSocket at `/eventlog`. It also serves a few HTTP routes.

- **Storage**: `SqlEventLogServerUnencrypted` stores accepted events in `effect_*` tables. These are the source of truth.
- **Projection**: server handlers write `character_projection` in the _same_ SQL transaction as the event insert. Drizzle shares Effect's `SqliteClient`, so the two cannot drift.
- **Authorization**: generic `SyncAuthorization.ts` resolves the EventLog principal and dispatches authorization; character existence and owner/editor role SQL policy live in `CharacterServer.ts`. Owners and editors can write; viewers are read-only. Access lives in plain SQL tables, never in events.
- **Identity**: a Better Auth session identifies the user; each browser creates a key pair and registers it through `POST /identities`. Server debug routes require a valid session, and `/dev/permissions` also requires the character's owner role.

Each character is its own sync store (`character:<id>`) and journal. One account-level WebSocket is shared across that account's character stores.

### Authentication demo

The server uses Better Auth through `better-auth-effect`'s native `EffectSqlAdapter` on Effect's `SqlClient`; the browser uses the Better Auth client SDK for sign-in, session checks, and sign-out, with Atom state for the app's offline account hints. Effect `HttpClient` handles app-specific endpoints. Sign in with the email/password form. Owners can grant editor or viewer access to an existing user, update that user's role, or remove access for the selected character. Editors can read and write; viewers are read-only. Access changes are server-enforced and are not queued offline.

Only the seeded demo accounts can sign in. There is no signup, email delivery or verification, password reset/change, global admin, persona shortcut, or dev-login bypass. The secret in `.env.example` and the credentials below are public demo material; keep this app local and never reuse them for a deployed service.

Sessions last 30 days and are extended after a day by an auth request; session checks are request-driven, with no background or tab-focus polling. If a session expires, the cached account remains editable offline; reconnect and sign in again as that same account to resume syncing. Explicit sign-out is online-only: it waits up to two seconds for pending edits to flush, ignores flush failure, then signs out on the server. Journals are preserved, and sign-out is broadcast to tabs in this browser session; it does not end other sessions for the account. With no cached account, account selection/sign-in requires a connection.

On both seeded characters Alice is owner, Bob is editor, and Charlie is viewer. Owners can change an existing member's role; owners and editors can read and write, while viewers can only read.

The editor includes character-scoped outfits and an account-private **Saved references** list. Bookmarks store target IDs only. If access to a referenced character is revoked or the target is otherwise unavailable, the UI hides its metadata and still lets the account remove the reference. Loading and write failures are shown separately from an empty list.

## Character directory

The home page lists characters the signed-in user currently may access, with name, species, status, archive state, role, and local-pending status. The authenticated `GET /directory` endpoint joins current access rows to the scalar character projection and returns a complete `{ _tag: "Snapshot", userId, rows }` when called without parameters. Any query parameter instead returns `{ _tag: "Query", userId, rows }`; it supports literal substring search across name/species, status and archive filters, and sorting by name/species/status (default name ascending). The UI filters its loaded rows locally; search, filters, and sort are URL state, so reload, back, and forward preserve them. See `src/directory/Directory.ts`, `src/server/directory/query.ts`, and the `/directory` route in `src/server/Http.ts`.

The directory first renders the last-known snapshot and overlays local scalar state for known character IDs. Local projection reads existing identity and journal data; it does not activate character replicas or write journal events. Pending scalar edits appear immediately and remain overlaid until acknowledged and a later server snapshot supplies canonical state. A full snapshot is also the membership check: a character absent from it is hidden and its selected editor loses access; offline, only last-known membership is available, so a server-side revocation cannot erase already cached data until reconnection. Cache decode errors are surfaced; a successful snapshot refresh replaces the cached snapshot. See `src/directory/Client.ts`, `src/directory/LocalProjection.ts`, and `src/directory/Runtime.ts`.

Directory refresh runs when opened, manually requested, on reconnect or when the visible tab resumes, and every 30 seconds while visible and online. To try it, sign in with Alice or Bob, search/filter/sort the **Characters** list, select a character, then use **Go offline** in the sync status bar and edit a scalar field; the directory shows the local change as pending. Reconnect to sync and refresh canonical directory data. The directory **Refresh** button is disabled when the browser reports offline; **Go offline** is a per-character sync setting and does not itself disable browser networking.

## Architecture and feature recipes

The domain owns schemas, EventGroups, implementation services and handlers. `Replica.open` owns the shared scoped journal/replay/sync lifecycle. The account runtime shares transport across stores but does not combine their state.

The core Effect/Stream service APIs and `Replica.open` error/requirement shape are stable. Server composition derives the wire EventGroup from the pure contract inventory, derives native server handler composition from a checked implementation inventory, and uses the same typed implementation requirement at production startup. Feature runtimes expose read-only native Atom queries and native runtime commands; the UI consumes those directly without copied writable reference bags or per-query forwarding fibers.

```text
feature model + descriptor + replica definition
                  │
        account Atom runtime
        ├── Replica.open (scope, journal, replay, sync status)
        ├── feature-owned service and handler Layers
        └── feature-specific Atom view

feature contract ── server registration + auth policy + handler Layer
                                  │
                    Server.layer(options, implementationLayers)
```

### The native composition pattern

`ReplicaDefinition` has no generic mutable state bag or CRUD DSL. Each definition provides an implementation `layer(args, runtime)` that constructs feature services and native EventLog handlers. `runtime.handle(entry, effect, event?)` is the borrowed capability for serializing live events with replay and recording successful application; feature handlers remain ordinary `EventLog.group` and `EventRow.handler` code. `Replica.open(definition, args, platform)` opens one scoped instance and returns a context containing those feature services:

```ts
const readBookmarks = Effect.scoped(
  Effect.gen(function* () {
    const opened = yield* Replica.open(definition, userId, platform)
    const service = Context.get(opened.context, Bookmarks)
    return yield* service.all
  }),
)
```

`Replica.open` requires the caller to supply `ReplicaPlatform` explicitly and run inside an Effect Scope; this demonstrates a one-shot scoped read. In the app, `makeReplicaAtoms` in `src/sync/ReplicaRuntime.ts` owns longer-lived scopes and account transport. `Context.get` retrieves a feature's service; `BookmarksRuntime` and `CharacterRuntime` expose readonly native Atom queries and native runtime commands. This is native Effect service and Layer composition, not cloning an engine or mutating a definition with `.add(...)`.

### Add a replicated scalar field

Scalar model fields live in the `Schema.Struct` used by the `EventRow`; `CharacterRow.patch` uses EventRow's per-field LWW behavior. Add the field to `Character` in `src/character/Character.ts`, seed it in `src/server/seed.ts`, expose it through `CharacterReplicaService`/the `CharacterRuntime` adapter as needed, and update any consumer. If SQL projection code enumerates fields or patches, update its `SqlSchema` handler and Drizzle schema/migration too. The current character SQL handlers explicitly enumerate values, so the projection is not an automatic ORM mirror. Test concurrent patches and journal replay. Event tags are versioned, but the demo promises neither old-client compatibility nor migration of old local journals.

### Add a model within an existing replica

Outfit is a child model in the character EventGroup. Its composite key and payload bind each row immutably to its character:

```ts
export const OutfitRow = EventRow.make("OutfitRow.v1", {
  key: {
    fields: ["characterId", "id"],
    derive: ({ characterId, id }) => JSON.stringify([characterId, id]),
  },
  schema: Outfit,
  error: CharacterPersistenceError,
})

export const CharacterEvents = EventGroup.empty
  .add(CharacterRow)
  .add(OutfitRow)
  .add({
    tag: "CharacterDocumentUpdated.v1",
    primaryKey: (payload) => payload.characterId,
    payload: CharacterDocumentUpdated,
  })
```

In `src/sync/CharacterReplica.ts`, project outfits with the keyed map helper and register the row handler. The helper upserts on set, ignores patches for missing rows and makes removal idempotent:

```ts
const outfits =
  yield *
  makeMapProjection<Outfit, string>((row) =>
    JSON.stringify([row.characterId, row.id]),
  )

handlers.handle("OutfitRow.v1", (options) =>
  runtime.handle(
    options.entry,
    EventRow.handler(OutfitRow, {
      set: outfits.set,
      patch: (key, fields) =>
        outfits.patch(JSON.stringify([key.characterId, key.id]), fields),
      remove: (key) =>
        outfits.remove(JSON.stringify([key.characterId, key.id])),
    })(options),
    { event: "OutfitRow.v1", summary: describeRow(options.payload) },
  ),
)
```

`CharacterReplicaService` exposes outfit queries; `CharacterRuntime` owns the `setOutfit`, `patchOutfit`, and `removeOutfit` commands. Add payload decoding and store-membership validation in `src/character/CharacterDescriptor.ts`, plus server handlers and authorization/validation in `src/character/CharacterServer.ts`. If an SQL patch enumerates model fields, update it too; a schema change alone does not update SQL materialization.

Character compaction registers native EventRow compaction for `CharacterRow` and `OutfitRow`, and merges contiguous `CharacterDocumentUpdated.v1` entries with Yjs during the unencrypted SQL server subscriber-backlog compaction. The Yjs policy is not used for encrypted remote history. Compaction also builds a temporary cold-replay view from the local journal; it leaves the original journal and pending entries unchanged, and marks original entry IDs applied only after the view replays successfully. It does not provide global history compaction or physical pruning. Test composite-key isolation, replay equivalence and server validation for child rows. Archive is not outfit deletion, and cascade behavior needs an explicit domain policy.

The public feature command signatures are the ones on `CharacterRuntime`: `setOutfit(outfit: Outfit)`, `patchOutfit(id: Outfit["id"], fields: Partial<Omit<Outfit, "id" | "characterId">>)`, and `removeOutfit(id: Outfit["id"])`. They issue `OutfitRow.set`, `.patch`, and `.remove` through the native EventLog client. No extra mutation type or DSL is needed.

### Introducing a new vertical

The scalar-field and child-model recipes above extend the existing character vertical. Prefer that when the data belongs to the character's access rules, journal and lifecycle. Create a separate vertical only when it has an independent access, synchronization, or lifecycle boundary; a new table alone is not a reason to create a replica. Bookmarks is the concrete worked example below: it is private to an account, has its own store, journal and identity, and deliberately does not depend on access to its referenced character.

The domain vertical owns its model, native EventGroup, descriptor/store identity metadata, feature service and handlers, compaction policy, and server-side authorization/validation. The existing address resolver supplies physical browser storage identity; do not build a parallel resolver. Generic `Replica.open` and account activation already provide identity initialization, journal/replay, transport, sync status, and lifecycle, so these do not need per-feature replacements. Application composition still needs to register the feature's pure `ApplicationReplicaContracts` entry and its checked server implementation/registration; those inventories derive wire events and handler composition, so there is no separate per-tag decoder switch or manual handler list. Keep SQL projections only when the feature needs a materialized query projection; otherwise use `RowProjection.journalOnlyHandler` on the server. Expose readonly query Atoms and feature-owned native write commands to the UI through the existing account runtime.

Bookmarks shows the actual full shape across `src/bookmarks/Bookmarks.ts`, `BookmarksDescriptor.ts`, `BookmarksReplica.ts`, and `BookmarksServer.ts`. Define the model and EventGroup:

```ts
export const Bookmark = Schema.Struct({
  characterId: Schema.NonEmptyString,
  createdAt: Schema.Date,
})
export type Bookmark = typeof Bookmark.Type

export const BookmarkRow = EventRow.make("BookmarkRow.v1", {
  key: "characterId",
  schema: Bookmark,
})
export const BookmarkEvents = EventGroup.empty.add(BookmarkRow)
export const BookmarkCompaction = EventRow.compaction(
  BookmarkEvents,
  BookmarkRow,
)
```

The `BookmarksDescriptor` binds that EventGroup to `bookmarks:<userId>`, parses the store ID, declares a non-empty key schema and names the logical journal. Its `decodeEntry` decodes the native payload and derives the primary key; `makeReplicaDescriptor` supplies descriptor validation.

The actual descriptor constructor is compact because the generic descriptor derives decoding/key validation from the native EventGroup:

```ts
export const BookmarksDescriptor = makeReplicaDescriptor({
  events: BookmarkEvents,
  store: {
    keySchema: Schema.NonEmptyString,
    make: bookmarkStoreIdFor,
    parse: userIdFromBookmarkStoreId,
    journalDatabase: bookmarksJournalDatabaseFor,
  },
})
```

The definition exposes a feature service and uses a projection layer plus an EventLog handler layer. Here are the important parts of the real implementation:

```ts
export interface BookmarksService {
  readonly get: (characterId: string) => Effect.Effect<Bookmark | undefined>
  readonly all: Effect.Effect<ReadonlyArray<Bookmark>>
  readonly changes: Stream.Stream<ReadonlyArray<Bookmark>>
  readonly set: (
    bookmark: Bookmark,
  ) => Effect.Effect<void, BookmarksReplicaError>
  readonly remove: (
    characterId: string,
  ) => Effect.Effect<void, BookmarksReplicaError>
}

export class Bookmarks extends Context.Service<Bookmarks, BookmarksService>()(
  "Bookmarks/Service",
) {}

const serviceLayer = Layer.effect(
  Bookmarks,
  Effect.gen(function* () {
    const projection = yield* Projection
    const client = yield* EventLog.makeClient(
      EventLog.schema(BookmarksDescriptor.events),
    )
    return {
      get: projection.get,
      all: projection.all,
      changes: projection.changes,
      set: (bookmark) => mapError("write", client(BookmarkRow.set(bookmark))),
      remove: (characterId) =>
        mapError("write", client(BookmarkRow.remove(characterId))),
    } satisfies BookmarksService
  }),
)
```

The handler uses `runtime.handle` around `EventRow.handler` to update the in-memory keyed projection. `ReplicaDefinition.make` then supplies descriptor, resource/user/identity keys, compaction, and the composed feature layer:

```ts
export const definition = makeDefinition<
  string,
  typeof BookmarksDescriptor.events,
  Bookmarks,
  never,
  EventLog.EventLog
>({
  descriptor: BookmarksDescriptor,
  resourceKey: (userId) => userId,
  userId: (userId) => userId,
  identityStorageKey: (userId) => `bookmarks-eventlog-identity:${userId}`,
  compaction: BookmarkCompaction,
  layer: (_userId, runtime) =>
    Layer.merge(serviceLayer, handlerLayer(runtime)).pipe(
      Layer.provide(projectionLayer),
    ),
})
```

The layer's requirements are inferred from the implementation and expressed as `R`; error type `E` remains typed. `Replica.open` supplies native EventLog/journal services and compaction composition. No replica constructor, legacy fallback, or definition mutation API is involved. Bookmarks are a private account replica; authorization checks account ownership and intentionally never resolves the bookmarked character.

The shared `definitionReplica(definition, argsFor, applicationLayers)` Atom builder requires the application Layer function explicitly. Its current feature calls pass `() => Layer.empty` because they have no extra client service requirements. If a definition needs app-specific services, the caller provides that Layer; the generic activation does not hide requirements behind a `never` fallback.

### Server authorization, handlers and projections

Each feature exports a server registration and native EventLog handler Layer. `bookmarksServer` validates decoded entries and uses account ownership for both reads and writes. `ApplicationReplicaContracts` is the pure, browser-safe descriptor inventory; `src/EventLog.ts` derives `ApplicationEvents` by merging the native EventGroups in that contract. The server-owned inventory in `src/server/ApplicationReplicaServer.ts` ties each contract to its checked handler Layer and registration policy, and derives the merged `ApplicationReplicaServerHandlers` from that inventory.

```ts
const applicationReplicas = {
  bookmarks: {
    handlers: serverHandlersFor(
      ApplicationReplicaContracts.bookmarks,
      BookmarksServerHandlers,
    ),
    register: (policy: ApplicationReplicaPolicy) =>
      bookmarksServer({
        exists: policy.accountExists,
        authorizeAccount: policy.authorizeAccount,
      }),
  },
  // character and preferences are composed the same way
}

type ApplicationHandlerLayer =
  (typeof applicationReplicas)[keyof typeof applicationReplicas]["handlers"]
const applicationHandlerLayers = Object.values(applicationReplicas).map(
  (replica) => replica.handlers,
) as [ApplicationHandlerLayer, ...ApplicationHandlerLayer[]]
export const ApplicationReplicaServerHandlers = Layer.mergeAll(
  ...applicationHandlerLayers,
)

export const ApplicationReplicaImplementationLayer: Layer.Layer<ApplicationServerServices> =
  Layer.empty

export const makeApplicationReplicaServer = (
  policy: ApplicationReplicaPolicy,
) =>
  makeReplicaServerWithRequirements<ApplicationServerServices>()(
    Object.values(applicationReplicas).map((replica) =>
      replica.register(policy),
    ),
  )
```

`makeReplicaDescriptor` derives payload decoding, the native primary key, and the typed decoded event/payload union from its EventGroup. A feature supplies only additional decoded membership validation where needed, such as Outfit-to-character association; it does not maintain a parallel per-tag decoder switch. `makeApplicationReplicaServer` composes registrations; `ReplicaServer` generic dispatch fails closed for unknown or ambiguous stores.

`ApplicationServerServices` derives from `EventGroup.ServicesServer<typeof ApplicationEvents>`. `ApplicationReplicaImplementationLayer` must provide every service required by the wire payload schemas; it is currently `Layer.empty` because the schemas need no services. Production startup uses the same typed final boundary as the compile/runtime proof:

```ts
export const provideImplementations = <A, E, R, IE, IR>(
  serverLayer: Layer.Layer<A, E, R>,
  implementationLayer: Layer.Layer<R, IE, IR>,
) => Layer.provide(serverLayer, implementationLayer)
```

`Server.layer(options, implementationLayers)` builds the root and calls `provideImplementations(serverLayer, implementations)`. Application root wiring derives one server registry from the database, then gives that same registry to generic authorization and store mapping:

```ts
const replicaServer = Effect.map(
  Database.Database,
  makeApplicationReplicaServerForDatabase,
)
const eventLogHandlers = EventLogServerUnencrypted.layerNoRpcServer(
  ApplicationLog,
  ServerHandlers,
).pipe(
  Layer.provide([
    EventLogStorage,
    makeSyncAuthorizationLayer(replicaServer),
    makeStoreMappingLayer(replicaServer),
  ]),
)
```

The runnable entry point uses `Layer.launch(Server.layer({ filename, port, auth }, ApplicationReplicaImplementationLayer)).pipe(NodeRuntime.runMain)`. Missing a serviceful decoder implementation therefore fails typechecking at the real startup boundary; `test/replica-server.test.ts` also has a negative compile check and a runtime startup test with the required decoder layer. Generic `SyncAuthorization.ts` resolves the EventLog principal/identity, records rejections and dispatches to the registry. Character existence and owner/editor role decisions (including their SQL queries) live in `CharacterServer.ts`; account ownership remains feature policy for preferences and bookmarks.

Character outfits have an optional SQL query projection. Their domain handlers use `SqlSchema` inside EventLog handling so accepted events and projection writes share the transaction. Bookmarks and preferences are journal/EventLog-only on the server. For any new SQL projection, add Drizzle schema/migration and handlers for explicitly enumerated projection columns; do not assume event schemas automatically create ORM mappings.

### Read and write in the UI

The generic definition does not expose a universal React hook. `makeReplicaAtoms` owns account activation and feature runtimes expose stable domain-shaped Atoms. For character state, `CharacterRuntime.makeAtoms` builds direct read-only query Atoms from service effects/streams, and `useReplica` returns that feature runtime:

```tsx
const result = useReplica(
  { serverUrl, userId, characterId },
  { permission, sessionExpired },
)
if (result._tag === "Failed") return <p role="alert">{result.error}</p>
return <LoadedCharacter replica={result.replica} />
```

`LoadedCharacter` consumes the readonly query Atoms and invokes the feature runtime's native Effect commands:

```tsx
function LoadedCharacter({ replica }: { replica: CharacterRuntime }) {
  const character = useAtomValue(replica.character)
  const outfits = useAtomValue(replica.outfits)
  if (AsyncResult.isFailure(character) || AsyncResult.isFailure(outfits))
    return <p role="alert">Could not read character or outfits</p>
  if (!AsyncResult.isSuccess(character) || !AsyncResult.isSuccess(outfits))
    return <p role="status">Loading character…</p>

  const current = character.value
  if (Option.isNone(current)) return <p>No local character yet.</p>
  return (
    <button
      onClick={() =>
        void Effect.runPromise(replica.patch({ name: "Luna" })).catch((error) =>
          console.error("write failed", error),
        )
      }
    >
      Rename {current.value.name}; outfits: {outfits.value.size}
    </button>
  )
}
```

In the app, `CharacterRuntime` also exposes `setOutfit(outfit)`, `patchOutfit(id, fields)`, and `removeOutfit(id)`. The feature service provides projection queries; the runtime adapter creates these commands from native EventRow operations via the opened EventLog client. The Atom owns the instance, and the component reports command failures as `CharacterEditor.tsx` does.

Bookmarks expose separate read and command Atoms. The component uses `useAtomValue` for the query and `useAtom` for the runtime commands:

```tsx
const rows = useAtomValue(replicaAtoms.bookmarks.rows(account))
const [setResult, set] = useAtom(replicaAtoms.bookmarks.set(account))
const [removeResult, remove] = useAtom(replicaAtoms.bookmarks.remove(account))

if (AsyncResult.isFailure(rows))
  return <p role="alert">Could not open bookmarks</p>
if (!AsyncResult.isSuccess(rows)) return <p role="status">Loading bookmarks…</p>

const saved = rows.value.has(characterId)
return (
  <button
    onClick={() =>
      saved ? remove(characterId) : set({ characterId, createdAt: new Date() })
    }
  >
    {saved ? "Remove bookmark" : "Bookmark"}
  </button>
)
```

`useAtom` command results expose failure/loading state for user feedback. Preferences follow the same pattern: `useAtomValue(replicaAtoms.preferences(account))` reads the settings object and `useAtom(replicaAtoms.setPreference(account))` writes an assignment. The native query Atoms are read-only; no writable SubscriptionRef copy or stream-forwarding fiber is required. Infrastructure references such as sync diagnostics and local scalar commit counters remain in their appropriate runtime scopes.

### Projections and domain operations

`RowProjection.makeMapProjection` is a small in-memory keyed projection adapter, not an event schema, persistence layer or business policy. For a journal-only native row with no materialized server projection, use `RowProjection.journalOnlyHandler(row)` rather than repeating no-op set/patch/remove callbacks. It still uses `EventRow.handler`, preserving native decoding and key validation; feature authorization and schema/resource validation remain separate and mandatory. Feature services define useful read operations (`get`, `all`, `changes`) and command methods; handlers materialize native EventRows. Server SQL projections are separate, rebuildable query state. Yjs document projection is its own character-owned service/bridge and unchanged document events travel through the character EventGroup.

For higher-level operations, put invariants in a feature service method and have it issue native EventLog events. Keep EventRow's LWW semantics for scalar fields, and use domain-specific event/command design where one operation must maintain a business invariant. Avoid making a mutation language that shadows EventRow.

### Tests for a feature

Use focused Vitest integration tests against real EventLog behavior: model writes/readback, replay after reopening, cross-replica synchronization where applicable, key/resource validation, and server read/write authorization. For outfits see `test/outfit-integration.test.ts`, `test/outfit-validation.test.ts`, `test/outfit-authorization.test.ts`, and `e2e/outfits.spec.ts`; for bookmarks see `test/bookmarks-integration.test.ts`, `test/bookmarks-server.test.ts`, and `e2e/bookmarks.spec.ts`. Test the feature service's typed errors and projection stream as well as schema decode. E2E uses separate browser contexts.

The server's full directory snapshot is membership authority; the character EventLog is sync authority. Directory local projection reads the same account/server-resolved journal address but does not activate replicas or write events. A snapshot may be stale offline; remote revocation is learned on refresh. Manual offline mode is not access suspension.

## What went well

- **Native conflict semantics.** EventRow handles per-field scalar LWW; Yjs remains responsible for concurrent document edits.
- **Yjs over EventLog is simple.** Updates are opaque bytes. Yjs makes duplicates and reordering harmless. The bridge is about 120 lines.
- **No dual writes on the server.** The log and the projection commit in one transaction.
- **Effect SQL and Drizzle fit cleanly.** They share one connection, and drizzle-kit migrations ignore EventLog's own tables.
- **Reconnection is free.** Socket drops, server restarts, and real network loss all recover without our code.
- **Compaction is scoped.** Native EventRow compaction drops shadowed character/outfit edits from incoming remote batches and subscriber backlogs. Yjs merges contiguous updates in the unencrypted SQL server backlog and in a temporary cold-replay view; original local journal/pending entries and stored server history are not deleted. This is not a global history guarantee or physical pruning.
- **Tests run the real code.** Vitest drives the real replica against the real server in-process. Playwright drives independent browser contexts.

## Known limitations and production hardening

- **Rejected writes block sync.** A refused upload is retried forever, and every later edit to that character waits behind it. The rejected edits also stay applied locally. This needs an upstream EventLog API or a server-side compensation scheme.
- **Log growth.** Every keystroke can be an event, and the server never prunes history. Backlog/cold-replay compaction can reduce Yjs apply calls and catch-up bytes for eligible contiguous updates, but does not reduce reads, scans, or stored history and does not promise fewer bytes for every workload. Debounce scalar inputs and consider Yjs snapshots.
- **Yjs durability boundary.** Queued updates survive typed storage failures and retry automatically, but forced tab/process closure before persistence can still lose in-memory work; the 2-second shutdown deadline relies on an interruptible writer.
- **Replay cost.** Boot and catch-up reread the full journal; applied-entry tracking is unbounded for a replica lifetime. A compacted cold-replay view can reduce Yjs apply calls, but not journal reads/scans or storage.
- **Pending rejection.** A rejected upload stays pending and may block later writes in that store. There is no rollback/rebase recovery.
- **Freshness.** Connection/pending status is diagnostic, not a guarantee of pull freshness.
- **Many characters.** Each character has its own IndexedDB journal and remote EventLog store; an account runtime shares the socket/protocol across its stores.
- **Multi-tab.** The account transport and durable journals are shared by account; hints trigger journal rereads, not immediate shared in-memory projections. Missed hints recover on a later hint or browser wake.
- **Schema evolution.** Event tags carry a version, but there is no upcasting. This local demo does not promise old-client or local-data migration.
- **API stability.** All `effect/eventlog` modules are marked unstable.

## Getting started

Requires Node 24+ and pnpm. This setup runs the downloaded Node app locally; do not deploy it.

```sh
pnpm install
cp .env.example .env
set -a && . ./.env && set +a
pnpm db:reset   # fresh local database only: deletes data/server.db and sidecars, then migrates and seeds
pnpm dev        # keep this terminal's environment; app on :3000, sync server on :3001
```

The `.env` file is not loaded automatically by these scripts. The example sets the required `BETTER_AUTH_SECRET` (at least 32 characters), `BETTER_AUTH_URL`, and comma-separated `BETTER_AUTH_TRUSTED_ORIGINS` for the local app and auth server. The example secret and origins are for local use only. Use the reset command only for a fresh demo database or when deleting the existing local database is acceptable; this setup makes no data-preservation promise for an existing database.

Open <http://localhost:3000> and sign in with one of these public demo accounts. These credentials are intentionally checked into the repository and must never be used as production secrets:

| Account | Email                  | Password                  | Seeded role                |
| ------- | ---------------------- | ------------------------- | -------------------------- |
| Alice   | `alice@example.test`   | `Demo-only-password-123!` | Owner of `fox` and `wolf`  |
| Bob     | `bob@example.test`     | `Demo-only-password-123!` | Editor of `fox` and `wolf` |
| Charlie | `charlie@example.test` | `Demo-only-password-123!` | Viewer of `fox` and `wolf` |

### Open two independent replicas

Replicas must not share browser storage or a browser session. Use two browser profiles, or a normal and a private window; sign in to a different demo account in each and open the same character:

- Alice and Bob on `fox`

Click **Go offline** in the status bar to simulate offline editing. The toggle survives reloads of that tab. For a real offline reload of the app itself, use the production build (`pnpm build && PORT=3000 pnpm start`, plus `pnpm server`). The service worker only runs there.

## Database

Drizzle (`drizzle-orm`/`drizzle-kit` 1.0.0-rc.5, Effect SQLite binding) owns the app tables. EventLog creates its own `effect_*` tables at server start, and `drizzle.config.ts` excludes them.

| When you need to...                          | Run...             |
| -------------------------------------------- | ------------------ |
| Start over                                   | `pnpm db:reset`    |
| Apply migrations                             | `pnpm db:migrate`  |
| Create a migration after editing `schema.ts` | `pnpm generate:db` |
| Seed users, characters, access               | `pnpm db:seed`     |
| Browse the tables                            | `pnpm db:studio`   |

### Application query convention

Every application-owned database query helper uses `Effect SqlSchema` for both its inputs and results, for reads and writes. Build and execute Drizzle queries inside the `SqlSchema` `execute` callback; use its native cardinality helper (`findAll`, `findOneOption`, `findOne`, or `void`) for the result shape.

```text
typed inputs ──> SqlSchema ──> execute(Drizzle query) ──> typed results
```

Reuse an existing domain codec when it describes the same contract; use simple schemas such as `Schema.String` when appropriate. A query does not need a new named type just because it is a query. An `execute` callback may run multiple statements when they belong to the same existing transaction.

Do not bypass this boundary with plain SQL at your discretion. The specific exceptions are EventLog's native event-log internals, Better Auth's native adapter, migrations, and seeds.

`SQLITE_FILE` and `PORT` override the database file and server port.

With a custom `SQLITE_FILE`, create its parent directory and run `pnpm db:migrate && pnpm db:seed` against a fresh file. `pnpm db:reset` always removes the default `data/server.db` and its sidecars; it does not remove a custom database path.

## Tests

```sh
pnpm typecheck
pnpm test
pnpm lint
pnpm format:check
pnpm build
pnpm exec playwright install chromium                   # once
pnpm test:e2e                                           # Playwright vs dev app
E2E_PROD=1 APP_PORT=3300 pnpm test:e2e offline-shell    # production offline reload
```

- Historical checks before the latest native service/Layer and consumer/server composition work: 133 unit tests / 31 files, typecheck, lint (317 warnings), formatting, and build passed. These are not final verification of the current tree.
- Current checks: `pnpm typecheck` passed; `pnpm test` passed 153 tests / 35 files; `pnpm lint` passed with advisory Effect/TypeScript warnings; `pnpm format:check`, `git diff --check`, and `pnpm build` passed (build warnings: chunk size, bundler directive, and debug name). The focused compaction suite also passed 21 tests / 5 files.
- Browser verification: the original parallel dev run passed 33 tests, skipped 1, and had 1 identity-lock login timeout. A focused identity-lock test passed, but the timeout's cause remains unknown. One diagnostic full dev run passed 34 tests and skipped 1 production-only offline-shell case; isolated production offline-shell passed 1 test. The original timeout was not reproduced, and is not claimed fixed.
- Independent reviews cleared the deadlock, platform-address, and journal-only handler fixes. The deadlock regression is gated by a real native journal and passed with the old ordering reproducing the failure; this does not prove every possible history or concurrency schedule. The full browser suite includes the read-only journal probe case. Journal-only handling retains native validation; authorization and resource validation remain unchanged.
- Vitest substitutes platform storage/transport through `ReplicaPlatform`; tests exercise the real EventLog and server behavior where configured.
- Playwright scenarios use isolated temporary SQLite files and independent browser contexts; no app fixture/test-only hooks were added for the new acceptance cases.
- Preferences recovery uses a synthetic DOM focus event in a real browser; it tests that listener/replay path, not OS-level focus/visibility dispatch.

## Layout

```
src/character/   events, schemas, descriptors, server registration
src/replication/ shared descriptor, replica lifecycle, replay, status, projections
src/bookmarks/   private bookmark model, replica and server registration
src/sync/        character adapter, account activation, Yjs bridge, browser platform
src/server/      sync server, authorization, projections, Drizzle schema, seed
src/editor/      React UI: editor, status bar, debug panel
src/dev/         dev fixtures (users, characters, roles)
test/            Vitest integration and property tests
e2e/             Playwright tests
```
