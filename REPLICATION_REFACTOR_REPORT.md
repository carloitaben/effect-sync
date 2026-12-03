# Composable replication refactor

## 1. Existing architecture and baseline

The comparison base is `706a432d15e3ec37eebcd3d727eb537f287be8fa`. The original architecture had a working character replica, a separate preferences replica, an account activation runtime, and central authorization/handler dispatch. At that base, `src/sync/CharacterReplica.ts` was 765 lines and `src/sync/PreferencesReplica.ts` was 258 lines; `src/sync/ReplicaRuntime.ts` was 298 lines. The character replica owned journal startup, identity, replay, handlers, sync/status, scalar projection and Yjs integration. Preferences independently carried similar lifecycle, replay, journal and status machinery. The central server authorization module knew the known store types.

The ordinary addition workflow crossed event/schema definitions, client projection and handlers, server validation and handlers, authorization, optional Drizzle schema/migration and projection, runtime activation, UI and tests. The client journal was the durable local record; scalar state was rebuilt by replay, while Yjs updates represented collaborative text.

Baseline checks recorded at the comparison base: `pnpm typecheck`; `pnpm test` (18 files / 91 tests); `pnpm lint` (existing warnings); `pnpm format:check` (92 files); and `pnpm build` (existing bundle-size, module-level `use client`, and `debugName` warnings). E2E was not run at baseline.

The accepted scope was outfits as a character-owned model and private bookmarks as an independent account replica. The demo is fresh-state oriented: old-client compatibility, old local replica journal migration and preservation of old pending local events are explicitly not promised. This is not a deployment or migration guarantee.

## 2. Prior art

- **Effect RPC / HttpApi:** Borrowed the developer-facing composition idiom: typed contracts/groups, explicit handler registration, requirement inference and Layer composition. The implementation uses native EventGroup, EventLog handler Layers, Context services and typed server requirements, not an RPC-shaped custom mutation DSL.
- **effect-local:** Borrowed the separation of feature definitions and app lifecycle, plus the active-versus-remembered distinction as a useful way to reason about local directory reads. Its optimistic mutation reconciliation engine and canonical accepted-state model were not adopted; EventLog/EventRow remain the sync model.
- **LiveStore:** Borrowed the emphasis on declaring events and projections/materialization as first-class feature concerns. No LiveStore engine, schema system or SQLite client projection was introduced.
- **Replicache:** Its explanation of pending mutation, server acceptance/rejection and rebase clarified the semantics that this EventLog architecture does not provide. No Replicache engine or rebase algorithm was adopted.

The existing application and pinned Effect 4.1.5 EventLog APIs were treated as authoritative. Prior-art notes and inspected links are documented in the original research notes in the repository history; no packages or upstream changes were made for this work.

## 3. Implemented architecture

```text
domain model + descriptor + definition-owned service/handler Layers
                              │
account Atom runtime ── Replica.open ── native EventLog + journal + replay + status
      │                       │
      └── shared account transport; separate replica stores and projections

browser-safe contracts ── explicit application registry
                                  ├── domain authorization/validation
                                  ├── domain handler/compaction Layers
                                  └── optional transactional SQL projections
```

- **Model and definition:** EventRow/EventGroup retain event and conflict semantics. A domain descriptor binds the EventGroup to a validated resource key, native store ID and journal name, and decodes/validates event-to-resource association. `ReplicaDefinition.make` binds descriptor and identity/resource metadata to a feature-owned Layer, compaction Layer and sync policy.
- **Replica instance/runtime:** `Replica.open(definition, args, platform)` opens one scoped instance. It builds native EventLog/journal layers, serializes live handlers against replay, rebuilds state from journal entries, starts synchronization and exposes sync diagnostics/status. Feature services are retrieved from the returned Context with `Context.get`.
- **Feature services and projection:** The definition's `layer(args, runtime)` constructs feature Context services and EventLog handlers. `runtime.handle` is the borrowed per-instance capability to serialize handlers with replay and mark successful application. Feature code uses native `EventLog.group`, `EventRow.handler`, EventLog clients and Layer composition. `RowProjection` supplies a small in-memory keyed projection; it is not an ORM or domain policy.
- **Generic platform and feature ownership:** `ReplicaPlatform` and account-address helpers live in `src/replication/ReplicaPlatform.ts`; browser storage/transport are in `src/sync/BrowserPlatform.ts`. Feature modules own logical journal naming and config. `ReplicaRuntime` binds account scope through the shared address resolver. Browser discard scheduling accepts an existing resolved `ReplicaAddress` only; startup consumes its physical discard flag, while the directory's read-only journal path does not. Resolve once; no scope-based re-resolution or legacy overload is part of the API.
- **Journal-only server handlers:** `RowProjection.journalOnlyHandler(row)` delegates to native `EventRow.handler` with no-op projection callbacks. Preferences and bookmarks use it where no server projection is needed. Native decoding/key validation remain in force; authorization and resource/schema validation remain independent requirements.
- **Character replay ordering:** The `CharacterRow` handler enters `runtime.handle` before taking the initialization permit, so replay serialization and projection initialization do not deadlock. The regression is covered by `test/character-replay-deadlock.test.ts`; keeping the permit inside the replay gate preserves independent field updates.
- **Account runtime and Atom integration:** `src/sync/ReplicaRuntime.ts` shares account platform/address/transport and builds per-feature definition-family activations. Character, preferences and bookmarks have separate stores and projections. Feature runtimes expose readonly native query Atoms; components consume them with `useAtomValue`, and use native runtime command Atoms/`useAtom` for bookmark and preference writes. Character uses direct Effect commands on its `CharacterRuntime`. Query state is not copied into writable SubscriptionRefs or duplicated through forwarding fibers. Legitimate refs remain for sync/diagnostics and the scalar commit counter.
- **Explicit application requirements:** the generic `definitionReplica(definition, argsFor, applicationLayers)` builder requires its caller to supply an application Layer function. Existing domains pass `() => Layer.empty` only because they have no extra client service requirements. Any non-empty requirements remain visible and typed rather than being erased by a fallback.
- **Replay and cross-tab:** `JournalReplay` performs ordered restore and full-journal catch-up with applied-entry tracking. Cross-tab messages are invalidation hints to reread durable journal data, not event payloads. Browser identity creation requires Web Locks and fails explicitly when unavailable.
- **Status and pending:** `SyncStatus` owns per-replica connection/pending/diagnostic state. Pending inspection uses `withRemoteUncommited` plus a private failure sentinel so inspection does not advance upload acknowledgment. This is isolated infrastructure, not an upstream read-only pending API.
- **Server composition:** `ApplicationReplicaContracts` is the pure browser-safe descriptor inventory. `src/EventLog.ts` derives the native application wire EventGroup from those contracts. A checked server implementation inventory ties each contract to its handler Layer and registration policy; native handler Layer merge derives from that inventory. `ReplicaServer` dispatches explicit registrations and unknown/ambiguous stores fail closed. The typed `Server.provideImplementations(serverLayer, implementationLayer)` boundary is the actual production startup boundary, so serviceful decoder requirements must be fulfilled there.
- **Descriptor decoding:** `makeReplicaDescriptor` derives payload decoding, native primary-key computation and the tagged decoded event/payload union from native EventGroup metadata. Domains provide only extra membership predicates (for example outfit character association), not a parallel list of event decoder branches.
- **Authorization and materialization:** Character existence and owner/editor role SQL policy live in `CharacterServer.ts`; generic `SyncAuthorization.ts` resolves the EventLog principal, records rejection and dispatches. Bookmark authorization checks account ownership without looking up target character metadata. Character SQL projection handlers share the EventLog transaction. Preferences and bookmarks are journal-only on the server.
- **Character bootstrap:** The private one-time-per-instance bootstrap capability distinguishes `uninitialized`, `journal`, and `bootstrap` provenance. It is not a public CRUD setter: only the trusted directory adapter supplies known snapshot/local overlay data, and it can seed only if journal replay left the projection uninitialized. A replayed remove or empty state is not reinterpreted as permission to seed from a stale snapshot.

Current feature-oriented layout:

```text
src/
├── character/     # character/outfit schemas, descriptor, server policy/handlers
├── preferences/   # preference schema, descriptor, runtime, server handlers
├── bookmarks/     # private model, descriptor, replica services, server handlers, UI
├── replication/   # descriptor, definition, scoped lifecycle, replay, status, projection
├── sync/          # account activation, character facade, platform, Yjs bridge
├── directory/     # server snapshot, local journal projection, access binding
└── server/        # application composition, authorization, EventLog/HTTP server, DB
```

## 4. Public API and feature examples

The API is stable for the current implementation; features use native Effect services and Layers rather than cloning the sync engine or mutating definitions through a DSL.

### Adding an existing-replica model

Outfit provides the concrete model shape. Its key is composite so character association is part of immutable row identity:

```ts
export const OutfitRow = EventRow.make("OutfitRow.v1", {
  key: {
    fields: ["characterId", "id"],
    derive: ({ characterId, id }) => JSON.stringify([characterId, id]),
  },
  schema: Outfit,
  error: CharacterPersistenceError,
})
```

The feature adds the row to `CharacterEvents` and `CharacterCompaction`, decodes and validates its payload in `CharacterDescriptor`, materializes it in the character definition Layer, exposes projection queries through `CharacterReplicaService`, registers EventLog server handlers and validates membership in `CharacterServer`. `CharacterRuntime` builds the native domain commands from `OutfitRow` operations through the opened EventLog client. Optional SQL query materialization requires the Drizzle schema, migration and explicit SQL handlers as well. A field added to a SQL patch/projection handler requires that handler to change; the schema alone does not update a field-enumerating SQL patch.

Writes use native EventRow operations:

```ts
replica.setOutfit(outfit)
replica.patchOutfit(outfit.id, { name: "Winter look" })
replica.removeOutfit(outfit.id)
```

These are the actual `CharacterRuntime` methods. They use native `OutfitRow.set`, `.patch` with composite key `{ characterId, id }`, and `.remove` through the opened EventLog client. The method parameter types are inferred from `Outfit`; no additional patch DTO or mutation API is needed.

### Creating a new replica type

Bookmarks is the implemented example. The exact model is `Schema.Struct({ characterId: Schema.NonEmptyString, createdAt: Schema.Date })`, keyed by `characterId`, registered in `BookmarkEvents`, with native `BookmarkCompaction`. `BookmarksDescriptor` owns store/journal naming and decoding. Its service exposes `get`, `all`, `changes`, `set` and `remove`; writes map failures into the typed `BookmarksReplicaError`.

The real definition signature and implementation are in `src/bookmarks/BookmarksReplica.ts`:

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

`Bookmarks` is a `Context.Service<Bookmarks, BookmarksService>`. `serviceLayer` constructs it from the projection and native EventLog client; `handlerLayer(runtime)` uses `EventLog.group` and `EventRow.handler`, wrapped by `runtime.handle`. `projectionLayer` provides the service requirement. The definition's `R` captures its native EventLog requirement, and `E` remains the typed error channel. No generic `makeState`, state bag, or legacy constructor is part of this API.

### Opening and consuming

The general scoped opening pattern is:

```ts
const readBookmarks = Effect.scoped(
  Effect.gen(function* () {
    const opened = yield* Replica.open(definition, userId, platform)
    const service = Context.get(opened.context, Bookmarks)
    return yield* service.all
  }),
)
```

`Replica.open` requires the caller to provide `ReplicaPlatform` explicitly and must run in an Effect Scope; this demonstrates a one-shot scoped read. In the application, `makeReplicaAtoms` owns longer-lived activation scopes and shares account transport. Its generic `definitionReplica` builder also requires an explicit application Layer function for non-native requirements. The character adapter projects service effects/streams directly into readonly Atoms. `useReplica` activates the character runtime; read character/outfit/status state via `useAtomValue(replica.character)` and `useAtomValue(replica.outfits)`, and use its native Effect methods for domain writes:

```tsx
function LoadedCharacter({ replica }: { replica: CharacterRuntime }) {
  const character = useAtomValue(replica.character)
  const outfits = useAtomValue(replica.outfits)
  if (AsyncResult.isFailure(character) || AsyncResult.isFailure(outfits))
    return <p role="alert">Could not read character or outfits</p>
  if (!AsyncResult.isSuccess(character) || !AsyncResult.isSuccess(outfits))
    return <p role="status">Loading character…</p>
  if (Option.isNone(character.value)) return <p>No local character yet.</p>

  return (
    <button
      onClick={() =>
        void Effect.runPromise(replica.patch({ name: "Luna" })).catch((error) =>
          console.error("write failed", error),
        )
      }
    >
      Rename {character.value.value.name}; outfits: {outfits.value.size}
    </button>
  )
}
```

In the app, `replicaAtoms.bookmarks` exposes `rows`, `set` and `remove` Atoms; component code uses `useAtomValue` for query and `useAtom` for runtime.fn commands:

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

The command results represent async failures and should be rendered as the actual `BookmarksPanel` and `CharacterEditor` do. Preferences use `useAtomValue(replicaAtoms.preferences(account))` and `useAtom(replicaAtoms.setPreference(account))`. There is no universal definition hook; these are feature-owned query and command shapes. Character has directly exposed runtime Effect commands, while bookmarks/preferences build command Atoms using `AtomRuntime.fn`.

### Server registration, auth and implementation Layers

The domain's `bookmarksServer` registration takes account existence and `authorizeAccount` Effects, validates decoded entries, and applies that same account policy to reads and writes. `ApplicationReplicaContracts` is the pure wire inventory; `ApplicationEvents` is derived from its native groups. The server-owned checked inventory pairs each contract with its handler Layer and registration. Handler composition derives its merged Layer from that inventory. Its policy includes character/account existence, character read/write authorization and account authorization; character role policy itself is implemented by `makeCharacterAuthorization` in `CharacterServer.ts`. `makeApplicationReplicaServer(policy)` composes registrations with `makeReplicaServerWithRequirements<ApplicationServerServices>()`.

`ApplicationServerServices` derives from `EventGroup.ServicesServer<typeof ApplicationEvents>`. `ApplicationReplicaImplementationLayer` is the explicit service implementation Layer consumed by `Server.layer`; it is empty today because the wire schemas require no services. Production `Server.layer` calls `Server.provideImplementations`, which provides that Layer against the server's full requirement. A focused negative compile assertion proves a serviceful payload cannot start without its decoder service; the companion runtime test supplies it and proves startup and native key validation succeed.

Character server policy and validation live in `src/character/CharacterServer.ts`, not in a generic store switch. Outfit payload membership is decoded and checked against the selected character store before authorizing the write. Bookmarks deliberately do not check target-character existence or access. Character's SQL handlers use `SqlSchema` in the same EventLog transaction; bookmarks/preferences use no SQL projection.

## 5. Before and after

Baseline counts are exact `wc -l` results from the comparison commit. Current counts are a source snapshot during implementation and include the new Effect-native architecture. These counts describe file movement/size, not complexity or total project cost.

| Concern                                |                                        Before |                                                                                                                                Current | What changed                                                                                                                                                |
| -------------------------------------- | --------------------------------------------: | -------------------------------------------------------------------------------------------------------------------------------------: | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Character lifecycle + Atom API         |       765-line `src/sync/CharacterReplica.ts` |                                                                                  `CharacterReplica.ts` 368 + `CharacterRuntime.ts` 328 | Generic lifecycle moved out; current total is 696 lines. Feature handlers, Yjs service, readonly query Atoms, directory binding and domain commands remain. |
| Preferences lifecycle + Atom API       |                   `PreferencesReplica.ts` 258 |                                                                              `PreferencesReplica.ts` 136 + `preferences/Runtime.ts` 80 | Current total is 216 lines; shared opener and direct readonly query/command Atom adapter.                                                                   |
| Account activation registry            |                       `ReplicaRuntime.ts` 298 |                                                                                                       `src/sync/ReplicaRuntime.ts` 372 | Registry owns definition-backed activation, account transport and feature Atom wiring; +74 lines in this file.                                              |
| Feature Atom adapters outside registry |             Per-feature startup/read plumbing |                          `CharacterRuntime.ts` 328, `preferences/Runtime.ts` 80, `bookmarks/Runtime.ts` 87, `directory/Runtime.ts` 382 | Explicitly reports separated query/runtime integration rather than folding all Atom code into a false one-file comparison.                                  |
| Shared lifecycle                       |                              No shared opener |                     `Replica.ts` 305, `JournalReplay.ts` 123, `SyncStatus.ts` 304, `ReplicaPlatform.ts` 86, plus definition/descriptor | Functionality moved into explicit generic infrastructure; not eliminated from the system.                                                                   |
| Journal replay                         |                              Per-replica code |                                                                                                                    One `JournalReplay` | Shared restore/catch-up and entry tracking.                                                                                                                 |
| Cross-tab hints                        |                          Per-replica concerns |                                                                                              Platform/recovery hints and shared replay | Durable journal reread remains the source of truth; hints are invalidations.                                                                                |
| Pending inspection                     |          Duplicated/inline lifecycle concerns |                                                                                              Shared pending inspection in `SyncStatus` | Centralized but still relies on the native sentinel workaround.                                                                                             |
| Identity / namespace                   |                 Domain-specific journal setup |                                                                                     Shared `ReplicaPlatform.resolveAddress` and opener | Physical account/server-local journal address is distinct from native store ID.                                                                             |
| Server routing / contracts             |        354-line closed `SyncAuthorization.ts` | `SyncAuthorization.ts` 221, `ReplicaServer.ts` 127, `ApplicationReplicaServer.ts` 174, `CharacterServer.ts` 252, `ServerHandlers.ts` 3 | Generic principal/rejection/dispatch separated from feature policy; wire and handler groups derive from checked inventories.                                |
| Server projection                      |                       `ServerHandlers.ts` 115 |                                                                              Domain server modules, primarily `CharacterServer.ts` 252 | Character projection remains transactional; other domains can be journal-only.                                                                              |
| Atom activation                        | Account runtime with replica-specific startup |                                                                                             `ReplicaRuntime.ts` + feature Atom modules | Generic activation is shared; direct readonly feature query Atoms and native runtime command Atoms remain feature-owned.                                    |
| Outfit model                           |                                        Absent |                                                                        Character row/event, projection, validation, handlers, UI/tests | Added model within existing character lifecycle.                                                                                                            |
| Bookmark replica                       |                                        Absent |                                                                               Bookmark vertical + explicit server composition/UI/tests | New independent account-scoped store and service, not just another table.                                                                                   |

Line counts use exact `git show <base>:<path> | wc -l` for baseline and current `wc -l` for the working tree at this report update. Current files include unrelated feature behavior and adapters, so sums are inventory, not authored-diff measurements. Character's compared files sum to 696 versus the old 765-line lifecycle; preferences' files sum to 216 versus 258. The account registry grew by 74 lines (298 to 372), while Atom integration is now also explicit in feature runtime files; it must not be hidden by quoting an earlier `ReplicaRuntime` snapshot. The generic platform type is owned once in `replication/ReplicaPlatform.ts`, not duplicated in the character module. Shared opener/replay/status modules add code. Server principal resolution/rejection stays generic while character permission logic moved to its feature. Line-count reduction is not proof of reduced total system size or cognitive load.

## 6. Correctness, compatibility and known limits

- EventLog remains the replication engine. EventRow retains field-level LWW; Yjs remains responsible for collaborative text merging.
- The native EventLog event and journal model remains the durable client record. Replay reconstructs in-memory state. Server character/outfit SQL projection writes share the accepted EventLog transaction.
- Existing feature event tags and native store IDs remain feature-owned. The refactor changes browser-local journal namespace/addressing to server/account isolation; old local replica data migration and old-client compatibility are not claimed. Fresh demo state is acceptable; do not infer compatibility from tests.
- No migration of old local journals, pending writes or persistence formats was implemented or validated. The refactor is not safe to characterize as preserving prior local user data.
- Directory authority comes from the latest full server snapshot. Offline clients cannot learn remote revocation until refresh. Filtered query omission is not membership evidence.
- Child membership is validated from decoded payloads and native keys; authorization is server-side. Bookmarks contain target IDs only and do not grant access or reveal target metadata.
- A rejected upload stays pending and may block subsequent writes in that store. Local optimistic application is not rolled back; there is no rebase/rejection recovery.
- Sync connection/pending state is diagnostic, not a confirmed pull-freshness guarantee.
- Replay/catch-up rescans the full journal and applied-entry tracking grows with the replica lifetime. The temporary cold-replay view uses registered native policies; it leaves the journal and pending entries unchanged and marks original IDs applied only after successful replay. It can reduce Yjs apply calls, not reads/scans/storage.
- Native EventRow compaction for character and outfit rows filters shadowed edits from incoming batches/subscriber backlogs. A separate Yjs policy merges contiguous document updates in the unencrypted SQL server backlog and cold-replay view, not encrypted remote history. The SQL backlog run may replace 24 updates with one, or produce two outputs for a mixed 26-entry case; measured payload bytes decreased in that test, not as a workload-wide guarantee. Neither path physically prunes stored history or guarantees fewer reads/scans.
- Browser identity initialization requires Web Locks; unsupported browsers fail explicitly. Real-browser unsupported-Web-Locks behavior has not been verified.
- The Yjs bridge retries typed storage failures in order with capped exponential backoff (maximum 10 seconds); defects terminate and remain observable. Shutdown's 2-second worker interrupt/flush deadline depends on an interruptible writer. Forced process/tab closure before durable storage can lose queued in-memory edits; an arbitrary uninterruptible Effect cannot be hard-bounded.
- Missed cross-tab hints recover on a later hint or browser wake path; this is not exhaustive proof for arbitrary schedules, out-of-order histories or missed-hint-plus-compaction cases.
- Effect's `effect/eventlog` modules are unstable APIs.

## 7. Validation implementation cost

Cost figures below are approximate source-scope observations, not a claim that the complete vertical was newly authored during one narrow validation step. The working tree includes the framework and features developed together, so additions are not cleanly attributable by diff alone.

### Outfit model in character replica

- **Domain model/contract:** `src/character/Outfit.ts` is 11 lines; `Character.ts` contains the outfit schema import, EventRow, EventGroup registration and compaction composition. These are domain/model concerns.
- **Client implementation:** `CharacterReplica.ts` includes projection state, service, and native EventRow handler; `CharacterRuntime.ts` adapts feature state and methods for app use. These are domain runtime/UI-adapter concerns, not a second shared sync engine. Its `runtime.handle` replay gate encloses the initialization permit in the `CharacterRow` handler.
- **Descriptor/server:** `CharacterDescriptor.ts` (36 lines) relies on generic native-group decoding and adds membership checks; `CharacterServer.ts` (252 lines) handles character policy, validation and SQL projection. Domain-specific server code, not reusable lifecycle.
- **Product/UI/tests:** `src/editor/CharacterEditor.tsx`, `src/server/db/schema.ts`, a migration, outfit-focused Vitest files and `e2e/outfits.spec.ts` are required for the implemented field, persistence, UI and behavior coverage.
- **Source evidence:** outfit-specific test files currently total 653 lines (`outfit-integration` 101, authorization 161, validation 147, compaction 244) plus 47 E2E lines. `Outfit.ts` is 11 lines; `CharacterDescriptor.ts` is 36 and `CharacterServer.ts` is 252 lines, but both include more than outfit-only logic. Client behavior is integrated into the larger character replica/runtime/editor files. A separate exact outfit-only LOC delta cannot be recovered because those files changed in the same refactor.
- **Approximate split:** the feature needs domain/model, client materialization/commands, membership validation/server policy and SQL projection, UI, migration and tests. The identifiable child-model addition is on the order of low hundreds of domain-specific lines, plus the 700 lines of outfit-focused tests/browser checks; this is a rough scope estimate, not a measured diff. Shared infrastructure was materially built/changed during the whole refactor; a similar child row after stabilization should not require generic replay, identity, transport, status or Atom lifecycle edits.
- **Generic infrastructure delta:** adding the outfit model required zero generic replication-infrastructure edits after the architecture was settled. `CharacterEvents`, its descriptor/feature implementation, domain server policy/projection, UI and tests are the feature integration surface. The shared `ReplicaDefinition`, opener, registry and server requirement typing were built alongside the original refactor and are not outfit-only cost.

### Independent bookmarks replica

- **Domain source inventory:** `Bookmarks.ts` 45 lines, `BookmarksDescriptor.ts` 18, `BookmarksReplica.ts` 121 and `BookmarksServer.ts` 43 total 227 lines of model/descriptor/service/handlers/policy. `Runtime.ts` adds 87 lines of direct query and `AtomRuntime.fn` command integration; `BookmarksPanel.tsx` is 91 lines. These are current file lengths, including imports/types/wiring, not pure product LOC.
- **Product/UI/tests:** bookmarks tests include 192 integration, 88 server and 80 E2E lines (360 total). Account store/identity configuration is in the domain descriptor/definition and application registration. There is no bookmarks SQL projection or migration.
- **Approximate classification:** 227 current lines across the bookmark domain's core files, 87 feature Atom-adapter lines, 91 panel lines, and 360 feature tests/browser-test lines. The vertical was built with the architecture, so those are source-volume measurements rather than exact added-code/effort measurements. A reasonable additional replica involves more domain registration than simply adding a table.
- **Shared changes during validation:** the generic replica lifecycle/descriptor/server contracts and server registry were introduced or shaped while implementing the refactor and validation vertical together. After stabilization, adding a separate replica does not require editing generic replay, lifecycle, authorization dispatcher, decoder or status code. It does require normal explicit application composition: add its pure descriptor to `ApplicationReplicaContracts`, add a checked handler/registration entry in `ApplicationReplicaServer`, and wire its feature Atom API in the app runtime. That is a product root composition change, analogous to registering another typed group, not editing generic infrastructure. It also requires its domain model, service/definition, server policy/handlers and tests.

The measurements are deliberately approximate because the code was implemented as a refactor plus validation features, not as isolated commits with independent authored-line attribution. They distinguish domain source from shared infrastructure by ownership and file evidence rather than pretending file length equals effort.

## 8. Tests and validation evidence

The following are distinct test epochs; numbers from before the latest native service/Layer and consumer/server composition work must not be presented as current green evidence.

- **Historical before latest architecture rewrite:** 133 unit tests / 31 files, 34 development E2E passed and 1 production-only case skipped, and an isolated production offline-shell E2E passed 1. These runs precede the native service/Layer architecture and are not final verification of the current tree.
- **Before final vision-driven completion:** whole-project typecheck and full unit suite passed (138 tests). Core-focused tests passed 19; frontend runs passed 45 and 36; server tests passed 26; core harness passed 41. These were pre-final completion runs.
- **Current full unit/static evidence:** `pnpm typecheck` passed; `pnpm test` passed 153 tests / 35 files; `pnpm lint` passed with advisory Effect/TypeScript warnings; `pnpm format:check` and `git diff --check` passed; `pnpm build` passed with chunk-size, bundler-directive and debug-name warnings. The focused compaction suite passed 21 tests / 5 files.
- **Current focused server evidence:** after the server composition/decoder/startup completion, 39 focused server/startup/security tests passed. Formatting and lint passed. These focused results are not whole-project verification.
- **Current browser evidence:** the original parallel development run passed 33 tests, skipped 1, and had 1 identity-lock login timeout. A focused identity-lock test passed, but the timeout cause is unknown. A diagnostic full development run passed 34 tests and skipped 1 production-only offline-shell case; isolated production offline-shell passed 1. The timeout was not reproduced, so it is not claimed fixed.
- **Review feedback:** core, frontend and server correctness reviews were clear. The GPT 6.1 Solvision architecture audit found all identified architectural must-fix gaps closed and the original developer-experience vision met.
- **Independent review clearance:** the deadlock, platform-address, and journal-only handler fixes are implemented and independently reviewed clear. The deadlock regression is gated by a real native journal; the old handler ordering reproduced the failure, and the fixed implementation passed. This does not claim exhaustive proof for every history or concurrency schedule. The full browser suite exercised the read-only journal probe. Journal-only handling uses native validation; authorization and resource validation remain separately enforced.
- **Known test boundaries:** synthetic DOM focus events test the actual focus listener/replay path but do not prove OS-level focus/visibility dispatch. Unsupported Web Locks behavior is source-level explicit failure, not real-browser verified. Forced process closure durability is not guaranteed by tests.

These are the current full-project and browser results after the four approved fixes. The unexplained timeout in the original parallel browser run remains a verification caveat.

Browser E2E requires the local app/server setup described in README; the reported development and production runs were serialized.

## 9. Remaining technical debt and upstream opportunities

- **Replay and applied set:** full journal reads/sorts on refresh and an applied-entry set that grows for the instance lifetime. A bounded checkpoint strategy needs journal sizes and native compaction behavior evidence.
- **Pending inspection:** `withRemoteUncommited` plus a private failing sentinel avoids checkpoint advancement but is awkward. A safe native read-only pending-entry/count API could remove this workaround.
- **Permanent rejection:** rejected writes remain pending poison pills; a product-level rollback/rebase or explicit discard strategy is unresolved and not implemented.
- **Pull freshness:** current pending/connection diagnostics do not establish that remote data is fully pulled and applied.
- **Compaction/retention:** row and Yjs compaction shape remote delivery/backlogs and cold replay only; neither physically prunes stored history or provides global retention. Yjs snapshots and any global retention policy are unresolved.
- **Selective sync and persistent local projections:** not implemented. Directory relies on server snapshot membership plus read-only local journal projection; SQL client projections/browser SQLite were not introduced.
- **Active versus remembered:** directory can inspect cached journals without activating every remote replica. More lifecycle policy and multi-account/session lifecycle edge cases remain.
- **Multiple tabs:** tested same-account flows exist, but broad arbitrary histories, missed hints combined with compaction, and all lifecycle races remain unproven. Hints are not shared live projection state.
- **Unconfirmed auth-state race:** `src/auth/State.ts` has a possible initiating/current-account mutation race in its async account flow. It was not reproduced, and no new reachability from this refactor is established. This report records it as an independent investigation item; no code change was made.
- **EventLog API stability:** all `effect/eventlog` APIs are unstable; app-level adapters isolate some use but do not remove upstream API risk.
- **Upstream seams:** useful candidates include safe pending inspection, reusable replay/catch-up primitives, surfaced sync freshness semantics, and composable server registration/typed service requirements. Domain authorization, resource association rules, local account/server namespaces, feature projections and UI adapters are app-specific and should remain local.

## 10. Final assessment: ten questions

Earlier core, frontend and server correctness reviews were clear. The four approved follow-up fixes are implemented, independently reviewed clear, and covered by the current full checks and browser runs (see §8).

1. **Does a new replica feel comparable to an Effect RPC group?** The shape is closer: define a descriptor, service/handler Layer and server registration, then compose it explicitly. It still requires a feature service, store contract, UI adapter and application registration; it is not one declarative RPC-group-like line.
2. **Does a new model feel like a database table?** A simple EventRow is table-like, but a replicated model also needs conflict semantics, client handler/projection, server validation/authorization, optional SQL projection and tests. The outfit case is notably more work than a schema/table alone.
3. **Are character/preferences primarily definitions and business logic?** More than before, but they still contain feature handlers, Yjs/service integration, domain runtime adapters and UI/runtime glue. They no longer own a duplicate complete lifecycle.
4. **Is generic replication implemented once where practical?** Shared scoped lifecycle, replay and status are centralized. Domain-specific projection and handler behavior remains distinct. Pending inspection still has an isolated native API workaround.
5. **Is server registration composable rather than centrally dispatched?** Yes: native wire groups derive from the pure contract inventory, native handlers derive from a checked server implementation inventory, and generic dispatch resolves typed registrations without domain-specific conditionals. The application inventory remains the deliberate explicit composition point.
6. **Has frontend simplicity been retained or improved?** Feature runtimes expose read-only native query Atoms and command Atoms/Effect methods directly. Components consume them with `useAtomValue`/`useAtom`; there is no copied writable query bag or forwarding fiber per query. A new replica does require app-root Atom wiring. The serialized browser suite passed as reported above.
7. **Are abstractions type-safe and understandable?** The seam uses native Context services, Layers, EventGroups and typed requirements. Serviceful descriptor decoding preserves its exact Effect requirement; focused compile-negative and runtime startup tests cover missing and provided decoder services. Whole-project typecheck passed; this supports static type safety, while browser/runtime proof remains a separate check.
8. **Was behavior/persistence compatibility preserved?** Runtime behavior goals were retained, but this is explicitly fresh-state scope: local journal namespace changed and old local data/client compatibility is not promised. No compatibility or migration result is claimed.
9. **What remains unnecessarily complicated?** Pending inspection sentinel, full-journal replay, applied-entry bookkeeping, directory/bootstrap coordination and auth-aware UI binding are the most intricate areas. They solve real current needs but merit focused future work.
10. **Which abstractions proved useful or should change?** Descriptor + definition-owned service/handler Layers and explicit server registration were exercised by three domains. The feature-owned API is useful; broadening it into a generic model DSL or universal Atom hook is not justified by these cases. Simplify only with further real feature use and completed review.
