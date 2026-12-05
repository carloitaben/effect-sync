# Character sync spike

This repo is a local-only demo of Effect v4's `effect/eventlog` as the sync layer of a multi-user character editor. Two people edit the same character, online or offline, and their edits merge. It is not configured or intended for deployment.

## How it works

Replicated edits are native events. The local EventLog applies and journals an event; sync sends the durable event to the server. Other replicas download events and apply them with native handlers.

```text
editor ─▶ native EventLog ─▶ local projection + IndexedDB journal
                                             │ upload (when online)
                                             ▼
other replicas ◀─ download ◀─ server authorization ─▶ one SQLite transaction
                                                     (event log + SQL projection)
```

| When you need...                       | Use...                              | Merge rule                  |
| -------------------------------------- | ----------------------------------- | --------------------------- |
| A scalar field (name, status, flags)   | an `EventRow` field                 | Last writer wins, per field |
| Free text two people type into at once | a `Y.Text` in the character's Y.Doc | Yjs CRDT merge              |

Scalars live in `CharacterRow.v1` events. Text edits are binary Yjs updates inside `CharacterDocumentUpdated.v1` events. Both are defined in [`src/character/Character.ts`](src/character/Character.ts).

### Browser lifecycle

[`ReplicaRuntime.ts`](src/sync/ReplicaRuntime.ts) shares one WebSocket protocol per active server/account runtime. Each character, preferences, and private bookmarks graph binds **one** store and projection; graphs share transport, not data. [`BrowserReplica.layer`](src/replication/BrowserReplica.ts) builds that bound graph. Internally, [`Replica.openLog`](src/replication/Replica.ts) resolves the address, initializes identity, installs native handlers, restores the in-memory projection from the journal, and starts sync and status observation. It is infrastructure, not the feature opening API.

[`ReplicaPlatform.ts`](src/replication/ReplicaPlatform.ts) defines the platform and address helpers; [`BrowserPlatform.ts`](src/sync/BrowserPlatform.ts) supplies browser storage and transport. The account resolver scopes physical journal addresses and related remote-ID, offline, discard, and hint keys by server and account. A physical address is not a native EventLog store ID. Browser identity startup requires Web Locks and fails explicitly when they are unavailable.

Discard scheduling accepts an already-resolved `ReplicaAddress`: resolve the feature's logical journal name once using the account resolver, then pass the address to `BrowserPlatform.scheduleDiscard`. Replica startup consumes the discard flag; directory journal reads do not.

### Access changes and local reset

Journal operations are fenced by an immutable generation lease in [`ReplicaFence.ts`](src/replication/ReplicaFence.ts). The platform binds that physical generation's journal through `journal(lease)`; reads and writes re-check the lease under a shared Web Lock, and a reset advances the generation under an exclusive Web Lock so an old activation fails closed instead of reading or writing the replacement database. Advancing the generation selects a new physical database but leaves the old database and its history in storage: the reset is a logical discard, not secure erasure. Cross-tab reset messages are invalidation hints: another tab rebuilds only after its own lease proves stale.

```text
confirmed viewer or no-access evidence
  ├─ advance the character journal generation (old leases fail closed)
  ├─ select a replacement incarnation, then close the old activation
  ├─ rebuild empty (read-only for a viewer, hidden for no access)
  └─ refetch the accepted directory snapshot (retry later if unavailable)
```

A confirmed viewer or no-access result resets that character's whole local journal generation, for example after an editor is downgraded or removed. A viewer rebuild is read-only and shows a revocation notice when the tab had editor access; no access keeps the editor and debug surfaces hidden behind a non-dismissible dialog. Pending entries from the discarded generation cannot upload later, including after editor access is granted again: the rebuilt activation starts on the new generation, not the old pending journal.

A viewer replacement resumes ordinary read-only sync once for each confirmed reset, even if that character was manually offline, so it can receive accepted state. The resume clears only that character's stored offline marker and does not run again for a failed reset retry or a later viewer snapshot. The user may pause it again, and repeated viewer snapshots do not undo that pause. A no-access reset does not clear the marker, so a later re-grant starts from the stored offline intent.

Only fresh evidence can reset. A destructive loss requires a current session authority; the evidence can be that authority or a complete directory snapshot newer than the authority observation. Cached or expired session evidence, no snapshot, or re-emitting the same authority cannot reset. Session expiry is therefore not revocation. If the accepted snapshot refetch after a reset fails, the UI reports the failure and retries when access updates; it does not claim that an unavailable network copy is canonical.

Access notices are native `<dialog>` elements opened with `show()`, not `showModal()`, so the directory and read-only editor remain usable behind them. Informational notices dismiss on Escape or Dismiss; the no-access notice does not.

### Server and authentication

[`src/server/Server.ts`](src/server/Server.ts) serves native unencrypted EventLog RPC over `/eventlog` and also serves HTTP routes. `SqlEventLogServerUnencrypted` stores accepted events in `effect_*` tables. Character and outfit handlers write their SQL projections in the same transaction as the event insert; Drizzle shares Effect's `SqliteClient`. Preferences and bookmarks are journal-only on the server.

A Better Auth session identifies the user. Each browser creates a key pair and registers it through `POST /identities`. Character owners and editors can write; viewers are read-only. Access lives in SQL, not events. Debug routes require a valid session, and `/dev/permissions` also requires the character's owner role.

The server uses `better-auth-effect`'s native `EffectSqlAdapter`; the browser uses the Better Auth client SDK for sign-in, session checks, and sign-out. Only the seeded demo accounts can sign in; there is no signup, password recovery, or dev-login bypass. Owners can grant, change, or revoke access for existing users. Access changes are server-enforced and are not queued offline; a confirmed viewer or no-access result resets the affected character's local journal generation as described above.

Sessions last 30 days and are extended after a day by an auth request. Checks are request-driven, with no background or tab-focus polling. If the session expires, the cached account remains editable offline; reconnect and sign in again as the same account to resume sync. Session expiry is not access revocation and does not reset the journal. Explicit sign-out is online-only and gives pending edits up to two seconds to flush before it signs out on the server, even if flushing fails. The sign-out flush stops the transport without recording manual offline intent, so the next sign-in does not start offline. It preserves journals and broadcasts sign-out to tabs in the same browser session.

The **Saved references** list stores target IDs only. If a target is missing or access is revoked, the UI hides its metadata but still allows removal. Bookmark authorization checks ownership of the bookmark store, not access to the target.

## Character directory

The authenticated `GET /directory` endpoint joins current access rows to the scalar SQL projection. A request without parameters returns `{ _tag: "Snapshot", userId, rows }`. A request with any query parameter returns `{ _tag: "Query", userId, rows }` and supports literal substring search across name/species, status and archive filters, and sorting by name/species/status (default name ascending). The UI filters loaded rows locally and stores search, filters, and sort in the URL. See [`Directory.ts`](src/directory/Directory.ts), [`query.ts`](src/server/directory/query.ts), and [`Http.ts`](src/server/Http.ts).

The last-known complete snapshot is the membership authority. The directory overlays local scalar state only for known IDs by reading existing identity and journal data without activating character replicas or writing events. Pending edits remain overlaid until acknowledged and refreshed from a canonical snapshot. A character omitted from a complete snapshot is hidden and the selected editor loses access; a filtered query is not membership evidence. Offline, the client only knows last-seen membership. Cache decode errors surface, and a successful snapshot refresh replaces the cache. See [`Client.ts`](src/directory/Client.ts), [`LocalProjection.ts`](src/directory/LocalProjection.ts), and [`Runtime.ts`](src/directory/Runtime.ts).

The directory refreshes on open, manual refresh, reconnect, visible tab resume, and every 30 seconds while visible and online. To try it, select a character, use **Go offline** in the sync status bar, edit a scalar field, then reconnect and refresh. **Go offline** pauses sync for that character, not browser networking. The directory **Refresh** button is disabled when the browser reports offline.

## Add a replicated vertical

Follow bookmarks when a feature has an independent access, journal, or lifecycle boundary. If the data belongs to a character, extend the character vertical instead. A new table alone is not a reason to create a replica.

```text
Model + event-backed Mutation + Query ─▶ Definition
                                          ├─ BrowserReplica.layer(bound owner, …)
                                          │   └─ ReplicaAtom.make ─▶ UI
                                          └─ app contract + server policy/handlers
                                              └─ ServerStore.layer / SyncServer.layer
```

This API follows the composition shape of `effect-local` at `4ad70672`, not its engine. `Mutation.make(name, { version, event })` wraps a native event to keep its wire tag, payload, key, success, and error semantics. The app supplies native journaling and protocol through a browser owner, not browser SQL. Each graph targets one bound resource, even when several share account transport. There is no SQL-backed optimistic mutation or rebase engine, and this API does not promise schema evolution, encrypted sync, or ephemeral replicas.

### Replication module relationships

The arrows show what is supplied to or composed into another module, not a sequence of network calls. These modules live in [`src/replication`](src/replication).

```mermaid
flowchart TD
  Model["Model<br/>schema + identity"]
  Mutation["Mutation<br/>native event + write handler"]
  Query["Query<br/>read operation"]
  Definition["Definition<br/>models + mutations + queries"]
  Descriptor["ReplicaDescriptor<br/>event decoding + resource metadata"]
  Contracts["ApplicationReplicaContract<br/>feature definitions + descriptors"]
  Policy["ResourcePolicy<br/>store routing + validation"]
  Browser["BrowserReplica<br/>bound resource + handlers"]
  Replica["Replica<br/>journal(lease), replay + sync lifecycle"]
  Atom["ReplicaAtom<br/>query + mutation atoms"]
  Store["ServerStore<br/>native handlers + authorization"]
  Server["SyncServer<br/>RPC server layer"]
  Native["Effect EventLog<br/>journal + replication"]

  Model --> Definition
  Mutation --> Definition
  Query --> Definition
  Mutation -->|"native event group"| Descriptor
  Definition --> Contracts
  Descriptor --> Contracts
  Contracts --> Policy
  Contracts -->|"application mutations"| Store
  Policy -->|"authorization"| Store
  Definition --> Browser
  Descriptor -->|"resource metadata"| Browser
  Browser --> Replica
  Browser --> Atom
  Replica --> Native
  Store --> Native
  Store --> Server
```

Feature code supplies the descriptors, definitions, handlers, and access policies. `ApplicationReplicaContract` checks that each descriptor's events match its definition; `ResourcePolicy` combines descriptor validation with feature authorization. `BrowserReplica` binds one resource, while `Replica` and `ServerStore` compose the native EventLog machinery on their respective sides.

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

### 2. Implement handlers and supply the browser owner

[`BookmarkHandlers.ts`](src/bookmarks/BookmarkHandlers.ts) implements the declared operations against a scoped in-memory `Projection` service. `.toLayer` takes a handler or a typed Effect that builds one:

```ts
const readBookmarks = ReadBookmarks.toLayer(
  Effect.map(
    Projection,
    (projection) => () => SubscriptionRef.get(projection.ref),
  ),
)

const writeBookmark = WriteBookmark.toLayer(
  Effect.map(Projection, (projection) =>
    EventRow.handler(BookmarkRow, projection),
  ),
)

export const layer = Layer.merge(writeBookmark, readBookmarks)
```

The app's `browserOwner` Layer supplies the account ID, platform, and shared transport state. [`BookmarksReplica.ts`](src/bookmarks/BookmarksReplica.ts) binds that owner to its account resource and provides the handler and projection Layers. The `changes` stream emits on subscription and invalidates queries when projected state changes; the browser replica routes native handlers through the replay gate.

```ts
const resource = {
  name: "bookmarks",
  resource: BookmarksDescriptor.resource,
  compaction: BookmarkCompaction,
}

export const layer = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.layer(BrowserReplica.accountResource(layerOwner, resource), {
    name: resource.name,
    definition: BookmarksDefinition,
    handlers: BookmarkHandlers.layer.pipe(
      Layer.provideMerge(BookmarkHandlers.projectionLayer),
    ),
    changes: Effect.map(BookmarkHandlers.Projection, (projection) =>
      projection.changes.pipe(Stream.map(() => undefined)),
    ),
  })
```

### 3. Wire read-only queries and concurrent commands

In [`ReplicaRuntime.ts`](src/sync/ReplicaRuntime.ts), `browserOwner` and `rawKey` refer to the app's account owner family and its encoded account key. The app builds the graph family with `makeReplicaAtoms({ platformFor, gateOnPendingAccess })`; its options are one object, not positional arguments. Each graph gets its store ID from the same account key:

```ts
const bookmarksLayer = Atom.family((rawKey: string) =>
  BookmarksReplica.layer(browserOwner(rawKey)),
)
const bookmarkGraph = accountGraphs((rawKey) =>
  ReplicaAtom.make(bookmarksLayer(rawKey)),
)
const bookmarkSpace = (rawKey: string) =>
  bookmarkStoreIdFor(decodeAccountKey(rawKey).userId)
```

The read-only query is `bookmarkGraph(rawKey).query(bookmarkSpace(rawKey), ReadBookmarks)(undefined)`; each command uses `bookmarkGraph(rawKey).mutation(bookmarkSpace(rawKey), WriteBookmark)`. Read and write Atoms share one resource scope. The account family keeps a graph reachable while a view or command holds its runtime, even across collection of weakly cached values. Concurrent command invocations each pin that runtime through startup and their write. There is no copied writable query state or per-query forwarding fiber.

The [`useBookmarks`](src/bookmarks/useBookmarks.ts) hook consumes those Atoms. Components pass native EventRow payloads and render `AsyncResult` loading and failure separately from an empty list:

```tsx
const { rows, writeResult, write } = useBookmarks(account)
// After checking rows, pass these callbacks to the loaded view:
const setBookmark = (bookmark: Bookmark) =>
  write(BookmarkRow.set(bookmark).payload)
const removeBookmark = (id: string) => write(BookmarkRow.remove(id).payload)
```

### 4. Compose the app server

Add the `{ definition, descriptor }` pair to [`ApplicationReplicaContracts`](src/replication/ApplicationReplicaContract.ts). It is browser-safe and derives the application's mutation set and native wire schema; do not add another event-tag inventory. Server startup checks matching descriptor event schemas and keys, rejects duplicate tags, and verifies that each declared native event has the matching registered handler. Store routing fails closed for unknown or ambiguous IDs; descriptor validation and authorization are separate from handler registration.

For bookmarks, [`BookmarksServer.ts`](src/bookmarks/BookmarksServer.ts) supplies the mutation handler with no SQL projection:

```ts
export const BookmarksServerHandlers = WriteBookmark.toLayer(
  journalOnlyHandler(BookmarkRow),
)
```

Add that Layer to [`ServerHandlers.ts`](src/server/ServerHandlers.ts) and bind the feature's resource policy in [`ApplicationReplicaServer.ts`](src/server/ApplicationReplicaServer.ts). The latter uses `SyncServer.layer(options).pipe(Layer.provide(storeMapping))` for RPC and `Layer.merge(ServerStore.layer(options), storeMapping)` for direct writes or in-process composition; both branches use `.pipe(Layer.provide(ServerHandlers))`. Handler construction errors and unsupplied services remain in the native Layer's `E` and `R`. Provide handlers, schema codec services, and handler dependencies with `Layer.provide`, not a separate list of type requirements. See [`test/replica-server.test.ts`](test/replica-server.test.ts) for serviceful decoding and handler provision.

[`Server.ts`](src/server/Server.ts) supplies storage and the native WebSocket RPC protocol:

```ts
const eventLogRpc = ApplicationReplicaServer.layer.pipe(
  Layer.provide([
    EventLogStorage,
    SyncServer.layerProtocolWebSocket({ path: SYNC_PATH }).pipe(
      Layer.provide(RpcSerialization.layerSchemaBinary()),
    ),
  ]),
)
```

`HttpRouter.serve` composes that RPC Layer with HTTP, auth, and the database. [`src/server/main.ts`](src/server/main.ts) launches it with `Layer.launch(Server.layer({ filename, port, auth })).pipe(NodeRuntime.runMain)`.

### Extend the character vertical instead

For a scalar, add the field to `Character` in [`Character.ts`](src/character/Character.ts), seed it as needed, and update consumers. For a child model, follow `OutfitRow`: its composite key `{ characterId, id }` makes character association part of row identity. Declare the native row and mutation, add any queries, include the row in native compaction, and extend the feature descriptor's membership check. [`CharacterHandlers.ts`](src/character/CharacterHandlers.ts) implements typed scalar/outfit reads and native mutation handlers. [`CharacterRuntime.ts`](src/sync/CharacterRuntime.ts) exposes `character`, `outfits`, and the keyed `outfit(id)` query plus `writeCharacter` and `writeOutfit` mutation Atoms. [`CharacterEditor.tsx`](src/editor/CharacterEditor.tsx) sends `CharacterRow` and `OutfitRow` payloads. If a SQL projection enumerates columns, update its `SqlSchema` handler, Drizzle schema, and migration too.

The live Y.Doc, bridge diagnostics, and one-time trusted bootstrap are local to the character runtime, not replicated model queries or generic writes. The scalar handler enters replay serialization before taking the initialization permit. Only the trusted directory binding can bootstrap an uninitialized projection from a known snapshot or durable local overlay; a replayed removal is not permission to seed stale data. Directory scalar commit observation runs only after a successful durable native write.

`YjsEventLogBridge.ts` records local Yjs updates and ignores updates applied from the log; `textareaBinding.ts` translates textarea input and preserves the caret on remote edits. The bridge retries typed storage failures in order with capped backoff (maximum delay 10 seconds); defects terminate observably. Shutdown gives interruption and flush a total two-second deadline with an interruptible writer. Forced closure before persistence can lose queued work; uncancellable writes cannot be hard-bounded.

### Check a feature

Use focused Vitest integration tests with native EventLog: writes/readback, journal replay, peer sync where applicable, resource/key validation, and server read/write authorization. See [`test/bookmarks-integration.test.ts`](test/bookmarks-integration.test.ts), [`test/bookmarks-server.test.ts`](test/bookmarks-server.test.ts), [`test/browser-replica.test.ts`](test/browser-replica.test.ts), and [`test/outfit-integration.test.ts`](test/outfit-integration.test.ts). Playwright exercises independent browser contexts in [`e2e/bookmarks.spec.ts`](e2e/bookmarks.spec.ts) and [`e2e/outfits.spec.ts`](e2e/outfits.spec.ts).

## Known limitations and production hardening

- **Rejected writes:** a refused or invalid upload stays applied locally and pending; it may block later writes in that store. There is no selective rollback or rebase. Native transport retries uploads automatically where the failure is transient, but a retry does not turn a permanent rejection into accepted state. Confirmed access loss is separate: it discards the whole character journal generation rather than selected events.
- **Access reset:** a confirmed viewer or no-access reset is a logical discard. It advances the generation and fences old activations, but the old IndexedDB generation may remain until browser eviction; it is not secure erase. The reset discards local state only; it cannot undo writes the server already accepted, and a later refetch does not become authoritative for past accepted events. The accepted snapshot refetch can fail after the local discard, in which case the UI reports the failure and retries, and does not claim a canonical remote copy while unavailable.
- **Replay and retention:** boot and catch-up reread the full journal and applied-entry tracking grows with the instance lifetime. Native row compaction shapes remote delivery. Contiguous Yjs updates merge in the ordinary unencrypted SQL server subscriber backlog and in a temporary local cold-replay view, not in remote-history compaction. Cold replay marks original IDs only after the view replays successfully. Neither path prunes stored history, changes local pending entries, or reduces journal read I/O.
- **Freshness:** connection and pending status are diagnostic, not a guarantee of pull freshness. A reset's resumed read-only sync is not a freshness guarantee. Cross-tab hints trigger durable journal rereads rather than sharing live in-memory state; missed hints recover on a later hint or wake.
- **Compatibility:** versioned event tags do not imply upcasting, old-client support, or migration of existing local journals and pending writes.
- **Native boundaries:** `effect/eventlog` is unstable. The pinned native decoder aliases erase types during heterogeneous lookup, so the checked descriptor keeps localized assertions. Authorization SQL/codec infrastructure failures become defects, not permission denials.

## Getting started

Requires Node 24+ and pnpm. Run locally; do not deploy this demo.

```sh
pnpm install
cp .env.example .env
set -a && . ./.env && set +a
pnpm db:reset   # fresh local database only: deletes data/server.db and sidecars, then migrates and seeds
pnpm dev        # keep this terminal's environment; app on :3000, sync server on :3001
```

These scripts do not load `.env` automatically. The example sets `BETTER_AUTH_SECRET` (at least 32 characters), `BETTER_AUTH_URL`, and comma-separated `BETTER_AUTH_TRUSTED_ORIGINS`. The example secret and the accounts below are public demo material. Use the reset command only when deleting the default local database is acceptable.

Open <http://localhost:3000>. On both seeded characters (`fox` and `wolf`), Alice is owner, Bob is editor, and Charlie is viewer.

| Account | Email                  | Password                  | Seeded role                |
| ------- | ---------------------- | ------------------------- | -------------------------- |
| Alice   | `alice@example.test`   | `Demo-only-password-123!` | Owner of `fox` and `wolf`  |
| Bob     | `bob@example.test`     | `Demo-only-password-123!` | Editor of `fox` and `wolf` |
| Charlie | `charlie@example.test` | `Demo-only-password-123!` | Viewer of `fox` and `wolf` |

Use two browser profiles or a normal and private window for independent storage and sessions. Sign in as Alice and Bob and open `fox`; use **Go offline** to pause sync in one tab. That toggle survives reloads of the tab. For a real offline reload of the app shell, use the production build (`pnpm build && PORT=3000 pnpm start`, plus `pnpm server`). The service worker only runs there.

## Database

Drizzle (`drizzle-orm`/`drizzle-kit` 1.0.0-rc.5, Effect SQLite binding) owns app tables. EventLog creates and owns `effect_*` tables, excluded by `drizzle.config.ts`.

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

Final verification on the isolated clean branch `feat/character-access-reset` (2026-12-05, based on `faf7cd4`): `NODE_OPTIONS=--expose-gc pnpm test` passed 243 tests across 43 files; `pnpm typecheck` passed; `pnpm lint` passed with 0 warnings and 0 errors (also under `--deny-warnings`); `pnpm format:check` passed over 158 files and `git diff --check` passed. The full development Playwright suite passed 37 tests and skipped 1 production-only case. The production offline-shell run passed 1; its webServer command (`pnpm build && PORT=3858 pnpm start`) built the app with only the existing advisory chunk-size, module-level-directive, and `debugName` warnings. Playwright used isolated SQLite fixture servers and temporary ports per test; no shared production data. No login or fixture startup timeout occurred. See [the refactor report](REPLICATION_REFACTOR_REPORT.md#8-tests-and-validation-evidence) for verification details and boundaries.

## Layout

```text
src/character/   character/outfit definitions, handlers, resource policy
src/bookmarks/   private bookmark definition, handlers, replica, UI
src/preferences/ preference definition, handlers, resource descriptor
src/replication/ operation definitions, browser/server Layers, replay, status, journal generation fence
src/sync/        account activation, browser platform, character adapter, Yjs bridge
src/directory/   directory snapshot, read-only journal projection, access binding
src/server/      application composition, authorization, HTTP, SQLite
src/editor/      editor, sync status, debug UI
test/            Vitest integration and property tests
e2e/             Playwright tests
```
