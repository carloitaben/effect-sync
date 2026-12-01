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

`CharacterReplica.make` (`src/sync/CharacterReplica.ts`) builds one replica per user and character:

- **Journal**: an IndexedDB database `journal:<user>:<character>`. It is the only durable client state.
- **Handlers**: apply events to an in-memory `SubscriptionRef` (scalars) and a `Y.Doc` (text). Local writes, remote events, and boot replay all run the same handlers.
- **Boot**: replays every journal entry in id order to rebuild memory. EventLog does not do this for you.
- **Remote**: a WebSocket to the server, built in a background fiber. The replica works offline from the first second.
- **Status**: connection hooks, a pending count, and captured EventLog logs. Together they drive the status bar.

React reads replica state through `useRef$` (`src/sync/ReplicaRuntime.ts`), which wraps each `SubscriptionRef` in an Atom.

The Yjs side is two small pieces:

- `YjsEventLogBridge.ts` turns each local Y transaction into one event. It ignores updates that came from the log, which prevents feedback loops.
- `textareaBinding.ts` turns textarea input into `Y.Text` inserts and deletes, and keeps the caret in place on remote edits.

### The server

`src/server/Server.ts` runs Effect's `EventLogServerUnencrypted` over a WebSocket at `/eventlog`. It also serves a few HTTP routes.

- **Storage**: `SqlEventLogServerUnencrypted` stores accepted events in `effect_*` tables. These are the source of truth.
- **Projection**: server handlers write `character_projection` in the _same_ SQL transaction as the event insert. Drizzle shares Effect's `SqliteClient`, so the two cannot drift.
- **Authorization**: `SyncAuthorization.ts` maps the uploading identity to a user, then the user to a role. Owners and editors can write; viewers are read-only. Access lives in plain SQL tables, never in events.
- **Identity**: a Better Auth session identifies the user; each browser creates a key pair and registers it through `POST /identities`. Server debug routes require a valid session, and `/dev/permissions` also requires the character's owner role.

Each character is its own sync store (`character:<id>`) and journal. One account-level WebSocket is shared across that account's character stores.

### Authentication demo

The server uses Better Auth through `better-auth-effect`'s native `EffectSqlAdapter` on Effect's `SqlClient`; the browser uses the Better Auth client SDK for sign-in, session checks, and sign-out, with Atom state for the app's offline account hints. Effect `HttpClient` handles app-specific endpoints. Sign in with the email/password form. Owners can grant editor or viewer access to an existing user, update that user's role, or remove access for the selected character. Editors can read and write; viewers are read-only. Access changes are server-enforced and are not queued offline.

Only the seeded demo accounts can sign in. There is no signup, email delivery or verification, password reset/change, global admin, persona shortcut, or dev-login bypass. The secret in `.env.example` and the credentials below are public demo material; keep this app local and never reuse them for a deployed service.

Sessions last 30 days and are extended after a day by an auth request; session checks are request-driven, with no background or tab-focus polling. If a session expires, the cached account remains editable offline; reconnect and sign in again as that same account to resume syncing. Explicit sign-out is online-only: it waits up to two seconds for pending edits to flush, ignores flush failure, then signs out on the server. Journals are preserved, and sign-out is broadcast to tabs in this browser session; it does not end other sessions for the account. With no cached account, account selection/sign-in requires a connection.

On both seeded characters Alice is owner, Bob is editor, and Charlie is viewer. Owners can change an existing member's role; owners and editors can read and write, while viewers can only read.

## Character directory

The home page lists characters the signed-in user currently may access, with name, species, status, archive state, role, and local-pending status. The authenticated `GET /directory` endpoint joins current access rows to the scalar character projection and returns a complete `{ _tag: "Snapshot", userId, rows }` when called without parameters. Any query parameter instead returns `{ _tag: "Query", userId, rows }`; it supports literal substring search across name/species, status and archive filters, and sorting by name/species/status (default name ascending). The UI filters its loaded rows locally; search, filters, and sort are URL state, so reload, back, and forward preserve them. See `src/directory/Directory.ts`, `src/server/directory/query.ts`, and the `/directory` route in `src/server/Http.ts`.

The directory first renders the last-known snapshot and overlays local scalar state for known character IDs. Local projection reads existing identity and journal data; it does not activate character replicas or write journal events. Pending scalar edits appear immediately and remain overlaid until acknowledged and a later server snapshot supplies canonical state. A full snapshot is also the membership check: a character absent from it is hidden and its selected editor loses access; offline, only last-known membership is available, so a server-side revocation cannot erase already cached data until reconnection. Cache decode errors are surfaced; a successful snapshot refresh replaces the cached snapshot. See `src/directory/Client.ts`, `src/directory/LocalProjection.ts`, and `src/directory/Runtime.ts`.

Directory refresh runs when opened, manually requested, on reconnect or when the visible tab resumes, and every 30 seconds while visible and online. The character sync protocol remains unchanged: its existing per-character local status scan is separate from directory refresh. To try it, sign in with Alice or Bob, search/filter/sort the **Characters** list, select a character, then use **Go offline** in the sync status bar and edit a scalar field; the directory shows the local change as pending. Reconnect to sync and refresh canonical directory data. The directory **Refresh** button is disabled when the browser reports offline; **Go offline** is a per-character sync setting and does not itself disable browser networking.

## Architecture map

The directory works offline, caches a server snapshot, and reads local scalar projection without starting a character replica. The diagrams below describe the implemented runtime ownership boundaries.

```text
SERVER                                      BROWSER
SQL access + character projection          account-scoped canonical directory cache
        │                                                │
        └─ authorized full snapshot ── HTTP ────────────┤
                                                         ├─ pending local overlay
CHARACTER EVENT LOG                                      │
native EventRow / Yjs ── WebSocket ──▶ active replica ──┴─ read-only journal reader
          ▲                              │
          └──────── native journal ◀────┘
                                         │
                              active-character binding
                              commits / ack → project / refresh
```

The server's authorized snapshot is the membership authority; the character EventLog is the write/sync authority. The directory reader only inspects existing identity and journal data (`src/directory/LocalProjection.ts`); it is not a second replica or writer.

```text
Route (`src/routes/index.tsx`)
  URL query, selected character, rendering, user actions, auth UI / logout policy
  ├─ account registry activation (`src/sync/ReplicaRuntime.ts`)
  │    account runtime: shared platform + transport / protocol lifecycle
  │    └─ directory runtime (`src/directory/Runtime.ts`)
  │         cache, snapshot refresh, local projection reader, cross-tab hints
  └─ active-character atom activation
       character replica (`src/sync/CharacterReplica.ts`)
       └─ active-character directory binding
            commit/ack observation + effective access gate
            authority inputs: outer auth permission/session-expired state
```

The active-character activation owns its replica and binding; the binding depends on the directory, never the reverse. The directory does not create a full replica, identity, Y.Doc, or remote connection. The route owns navigation and UI policy, not directory projection or access protocol. Outer auth supplies permission and session-expired facts through the existing replica seam; inner directory/runtime code does not read the auth registry.

```text
domain-owned feature              shared composition             directory-specific
character events/schema           identity + journal              snapshot/cache
server query/handlers             transport + account lifecycle   pending overlay
editor UI                         native replica atom              membership protocol
```

Prefer feature-owned behavior and shared composition over a generic sync framework. `src/character/Character.ts` owns event definitions; server handling and transport are composition seams; directory snapshot/overlay behavior belongs to `src/directory/`. `EventRow` remains the authority for scalar LWW—do not add a second LWW layer.

When a local scalar edit commits, it appears in the directory overlay while pending. Native acknowledgement clears pending; a causally later full server snapshot supplies canonical state and membership. An absent row in a filtered/query response is not revocation: only a full known snapshot can establish `Revoked`. `Unknown` is not `Revoked`; offline data can only reflect last-known membership. Manual offline mode is not access suspension. A directory read/refresh failure must not prevent the offline editor from starting.

## What went well

- **Convergence works.** All the concurrency scenarios pass: online edits, offline edits, conflicts, overlapping text, reloads, fresh replicas, server restarts. A property test with random on/offline interleavings across three replicas also passes.
- **Zero conflict-resolution code for scalars.** EventRow handles per-field last-writer-wins.
- **Yjs over EventLog is simple.** Updates are opaque bytes. Yjs makes duplicates and reordering harmless. The bridge is about 120 lines.
- **No dual writes on the server.** The log and the projection commit in one transaction.
- **Effect SQL and Drizzle fit cleanly.** They share one connection, and drizzle-kit migrations ignore EventLog's own tables.
- **Reconnection is free.** Socket drops, server restarts, and real network loss all recover without our code.
- **Compaction is safe.** It drops shadowed scalar edits from what fresh replicas download (4 entries instead of 33). It never deletes server history.
- **Tests run the real code.** Vitest drives the real replica against the real server in-process. Playwright drives independent browser contexts.

## What needs production hardening

The details for each are in [SPIKE_REPORT.md](SPIKE_REPORT.md#6-production-gaps).

- **Rejected writes block sync.** A refused upload is retried forever, and every later edit to that character waits behind it. The rejected edits also stay applied locally. This needs an upstream EventLog API or a server-side compensation scheme.
- **Log growth.** Every keystroke is an event, and the server never prunes history. Debounce scalar inputs, merge queued Yjs updates, and add Yjs snapshots.
- **Boot cost.** Each load replays the whole journal.
- **Sync status.** EventLog has no pending or ack API. The status bar polls the journal every second.
- **Many characters.** Each character costs one IndexedDB database and one socket. Hundreds of characters need a shared transport.
- **Multi-tab.** Two tabs do not share state or sockets. Use a SharedWorker or leader election.
- **Schema evolution.** Event tags carry a version, but there is no upcasting. A newer payload stops sync on older clients.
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

### Add a synced scalar property

When you need a new field that two people may edit, add it to the EventRow schema. This example adds `pronouns`.

1. Add the field to the row schema. It must accept absence, because old events don't have it:

   ```ts
   // src/character/Character.ts
   export const Character = Schema.Struct({
     id: Schema.String,
     name: Schema.String,
     // ...
     pronouns: Schema.String.pipe(
       Schema.withDecodingDefaultKey(Effect.succeed("")),
     ),
   })
   ```

   Keep the `CharacterRow.v1` tag. The change is backward compatible. Read the rules in the `EventRow` module docs before renaming or retyping a field: most such changes break old events.

2. Add the column to the server projection, with a default for existing rows:

   ```ts
   // src/server/db/schema.ts
   export const characterProjection = sqliteTable("character_projection", {
     // ...
     pronouns: text().notNull().default(""),
   })
   ```

   ```sh
   pnpm generate:db && pnpm db:migrate
   ```

   The server handlers pass whole rows and patches through, so they need no change.

3. Include the field in the seed's `CharacterRow.set(...)` in `src/server/seed.ts`.

4. Add an input that patches the field:

   ```tsx
   // src/editor/CharacterEditor.tsx
   <LwwInput
     testId="pronouns"
     value={c.pronouns}
     onChange={(pronouns) => patch({ pronouns })}
   />
   ```

5. Add a test in `test/sync.test.ts` that patches the field on one replica and reads it on another.

### Add a collaborative text field

When you need another free-text field, add a name to the shared Y.Doc. No schema or server change is needed: every text field travels in the same Yjs update event.

```ts
// src/character/Character.ts
export const DocumentFields = ["bio", "backstory", "notes"] as const
```

```tsx
// src/editor/CharacterEditor.tsx
<CollaborativeTextarea replica={replica} field="notes" label="Notes" rows={4} />
```

### Add a synced table

When you need many rows per character, define a new EventRow and put it in the character's store. This example adds outfits.

1. Define the row. Make the character id part of the key, so a row can never move between characters:

   ```ts
   // src/character/Character.ts
   export const OutfitRow = EventRow.make("OutfitRow.v1", {
     key: {
       fields: ["characterId", "id"],
       derive: ({ characterId, id }) => `${characterId}/${id}`,
     },
     schema: Schema.Struct({
       characterId: Schema.String,
       id: Schema.String,
       label: Schema.String,
     }),
   })

   export const CharacterEvents = EventGroup.empty
     .add(CharacterRow)
     .add(OutfitRow)
     .add({ tag: "CharacterDocumentUpdated.v1" /* ... */ })

   export const CharacterCompaction = Layer.merge(
     EventRow.compaction(CharacterEvents, CharacterRow),
     EventRow.compaction(CharacterEvents, OutfitRow),
   )
   ```

2. Update the write check. `authorizeWrite` in `src/server/SyncAuthorization.ts` rejects any entry whose primary key is not the character id. Accept your derived keys too, for example `entry.primaryKey === characterId || entry.primaryKey.startsWith(`${characterId}/`)`.

   > Skip this step and every outfit write is rejected, which blocks the whole character's sync.

3. Project it on the client. Add a `SubscriptionRef<ReadonlyMap<string, Outfit>>` in `CharacterReplica.ts`, handle `"OutfitRow.v1"` with `EventRow.handler`, and return a write helper. Keep the handler contract: `set` upserts, `patch` does nothing when the row is missing, `remove` is idempotent.

4. Project it on the server, if you need to query it. Add an `outfit_projection` table, run `pnpm generate:db`, and handle `"OutfitRow.v1"` in `src/server/ServerHandlers.ts`. It commits with the event.

5. Read it in React with `useRef$(replica.outfits)`.

6. Add tests in `test/` for two replicas writing different rows, and a viewer being rejected.

> To delete a character and its outfits, read the cascading-delete notes in the `EventRow` module docs. A parent `remove` doesn't resolve concurrent child writes.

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
pnpm test                                               # Vitest, Node, ~3s
pnpm exec playwright install chromium                   # once
pnpm test:e2e                                           # Playwright vs dev app
E2E_PROD=1 APP_PORT=3200 pnpm test:e2e offline-shell    # true offline reload, prod build
```

- Vitest swaps only the browser pieces (IndexedDB, WebSocket, localStorage) through `ReplicaPlatform`. Everything else is the real code.
- Each Playwright test starts its own sync server with a fresh SQLite file, and passes it to the app as `?server=`.

## Layout

```
src/character/   events, schemas, store ids, compaction
src/sync/        client replica, Yjs bridge, textarea binding, browser platform, React hooks
src/server/      sync server, authorization, projections, Drizzle schema, seed
src/editor/      React UI: editor, status bar, debug panel
src/dev/         dev fixtures (users, characters, roles)
test/            Vitest integration and property tests
e2e/             Playwright tests
```
