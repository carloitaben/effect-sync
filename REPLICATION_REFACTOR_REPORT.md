# Composable replication refactor

Status: implementation complete in the working tree on `refactor/composable-primitives`, over baseline `b846a74` (PR 29); source is frozen and independently reviewed. This report replaces the earlier one; it describes the final API rather than the migration history. A correctness review found and fixed one layer-memoization regression (see "Layer scope and memoization"). Unit, typecheck, lint, format, diff, and build checks pass, and post-fix Chromium single-worker browser validation is complete with one known fixture-readiness caveat recorded under Verification. This is not a production-readiness, cross-browser, storage-eviction, power-loss, or new-performance claim. HEAD is still `b846a74`; the implementation is uncommitted, and no commit or push was made.

Native `effect/eventlog` still owns journaling, validation, conflict handling, and remote sync. The iteration removed the per-vertical projection runtime/materializer boilerplate: an ordinary vertical now declares its table, one projection, journal-only write handlers, projection reads, and one constructor call, and the app root supplies storage and transport once.

## Public API

- **`Projection.eventRow(row, { version, table, schemaVersion })`** is the ordinary path. `Projection.version(table)` builds the narrow native version (the table plus `projection-progress` and `projection-meta`). The factory owns relevance, key parsing, payload and conflict decoding, the native `EventRow` resolver, and namespaced storage.
- **`Projection.make({ version, table, schemaVersion, isRelevant, keyOf, prepare })`** is the custom path (character presence/outfits). `prepare` returns `set | patch | modify | remove` row ops; the factory still owns the namespaced read/write/clear half against the exact native table.
- **The returned `ProjectionDefinition` is the feature surface:** `all` (apply-first), `persisted` (durable rows, no apply), `changes`, `rebuild`, `get` (validated runtime), `build` (provisioning). It is identified by the native table literal plus its row, and its frozen contract rejects a provider from a same-named table with a different definition (`ProjectionProviderMismatch`). `service` is `@internal`; ordinary handlers never take the raw tag.
- **`BrowserReplica.persistent(definition, { name, descriptor, projection, handlers, compaction })`** binds one account resource and derives the projection service, the journal-first lifecycle, the change stream, and an empty replay default. It requires the generic `BrowserReplica.Owner` and the one checked `ProjectionDatabase`, and returns `Layer.fresh(persistentResource(...))` so the feature's own services rebuild per build while the provided owner, protocol, and database stay shared per account.
- **`BrowserReplica.persistentResource(boundOwner, definition, { name, projection, handlers, locals, lifecycle?, changes?, replay? })`** is the specialized seam the character uses with its own bound owner (controlled identity/sync policy, cold document compaction), plus locals (live Y.Doc and directory-cache mirror), a structured-only `afterWrite` lifecycle, and document-only replay.
- **`ReplicaAtom.register(definition, { key, layer, spaceId })`** returns `{ at(key) }`, one stable `BoundGraph` (runtime, query atoms, command surface) per canonical encoded key. The key codec is the identity; the layer closes its own requirements.

## Before and after

Line counts from `git show b846a74:<path>` for the "before" column.

| Surface                                     | PR 29 (`b846a74`)                                                                        | Now                                                                                                  |
| ------------------------------------------- | ---------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Bookmark modules                            | 8 files                                                                                  | 6 files                                                                                              |
| Bookmark materializer + runtime             | `BookmarkMaterializer.ts` 46 + `BookmarksRuntime.ts` 58, separate modules                | deleted; `BookmarkProjection.ts` 46 and `BookmarkHandlers.ts` 77 hold table/definition and handlers  |
| Preference modules                          | 8 files                                                                                  | 6 files                                                                                              |
| Preference materializer + runtime           | `PreferenceMaterializer.ts` 52 + `PreferenceRuntime.ts` 53                               | deleted; `PreferenceProjection.ts` 73 and `PreferencesHandlers.ts` 80                                |
| Character materializer + projection runtime | `CharacterMaterializer.ts` 228 + `CharacterProjectionRuntime.ts` 53                      | deleted; `CharacterProjection.ts` 352 holds the `Projection.make` domain and presence/outfit logic   |
| Note fixture                                | `test/persistent/fixture.ts` 195 lines incl. native schema, controls, typed runtime      | 115-line feature + 157-line test harness (`test/persistent/harness.ts`)                              |
| Persistent constructor                      | `persistent(ownerLayer, { definition, runtime: { service, make }, handlers, locals })`   | `persistent(definition, { name, descriptor, projection, handlers, compaction })`                     |
| Atom registration                           | `accountReplica({ layer, spaceId, definition })` per vertical                            | `ReplicaAtom.register(definition, { key, layer, spaceId }).at(key)`                                  |
| Projection database                         | `ProjectionDatabase<Version>()` typed by a phantom version, same key, tables not checked | non-generic `ProjectionDatabase`; `use(version)` checks exact table declarations before the callback |

Six dedicated modules are gone: the two bookmark, two preference, and two character materializer/runtime files. The line-count drop is not all deletion, and it is not a total line reduction: the feature shrank, but the Note example as a whole grew from 195 lines to a 115-line feature plus a 157-line harness. Some code moved rather than vanished: the note's native schema, control-store creation, owner build, replica build, and row inspection moved into `test/persistent/harness.ts`, and the character materializer's storage half moved into `Projection.make`. The genuinely deleted part is the per-vertical construction: an ordinary feature no longer resolves the journal, binds the account owner, declares the control tables, or names a runtime service tag. What remains in the feature is the declaration (model, EventRow, mutation, query, table, one projection), the handlers, the permissions, and one composition call.

## Ordinary vertical recipe

The complete ordinary feature is [`test/persistent/fixture.ts`](test/persistent/fixture.ts); the shipped reference is [`src/bookmarks`](src/bookmarks).

```ts
// native table + narrow version
export const NoteProjectionTable = IndexedDbTable.make({
  name: "persistent-note-resource",
  schema: Schema.Struct({
    namespace: Schema.String,
    ...Note.fields,
  }),
  keyPath: ["namespace", "id"],
  indexes: { byNamespace: "namespace" },
})
// the settled projection
export const NoteProjection = Projection.eventRow(NoteRow, {
  version: Projection.version(NoteProjectionTable),
  table: NoteProjectionTable,
  schemaVersion: 1,
})
// journal-only write, apply-first read
export const NoteHandlers = Layer.merge(
  WriteNote.toLayer(Mutation.journalOnlyHandler(NoteRow)),
  ReadNotes.toLayer(() =>
    NoteProjection.all.pipe(Effect.orDie, Effect.map(toNotes)),
  ),
)
// one constructor call
export const NoteReplica = BrowserReplica.persistent(NoteDefinition, {
  name: "persistent-notes",
  descriptor: NoteDescriptor,
  projection: NoteProjection,
  handlers: NoteHandlers,
  compaction: NoteCompaction,
})
```

The feature imports no projection owner, materializer, runtime tag, control table, or journal binding. The app adds the table to `AppDatabase`, the contract to `AppReplicas`, a `ReplicaAtom.register` entry to `AppRuntime`, and the policy/handler to `AppServer`. Storage and transport come from the account root once; a vertical never wires its own.

The specialized path differs only where the feature has a real extra concern. [`src/character/CharacterReplica.ts`](src/character/CharacterReplica.ts) uses `persistentResource` with a bound owner, `locals` that hold the live Y.Doc and mirror presence into the directory cache after a structured write, a lifecycle that awaits materialization only for `WriteCharacter`/`WriteOutfit`, and replay of only `CharacterDocumentUpdated.v1`. Presence reduction, composite outfit identity, Yjs behavior, and per-tab semantics stay in feature code.

## Checked projection database

`AccountProjection` still owns one lazily opened account-scoped database per account runtime. It is exposed as one `ProjectionDatabase` capability with no version parameter, because a version-parameterized service key would imply one provider per version while a single owner serves them all.

Each projection calls `use(requestedVersion)`; before the callback runs, the capability compares every table in the requested version with the exact table declaration object on the opened query builder. A narrower request against an owner that declares more tables is accepted. Missing tables and same-name different-schema tables fail as typed `ProjectionDatabaseMismatch` (`missing-table`, `table-schema`) and write no row, progress, or meta, so a partial owner serves nothing corrupt. Merging two capability layers follows Context's normal last-provider-wins rule; the winner is still checked, so an incompatible winner fails visibly instead of serving rows. The stored-table check is not an object-store integrity audit and not authorization: the composition root must open the correct account, and the same schema under the wrong account is a composition bug the check cannot see.

Only after that subset check does the code narrow the shared query builder with a cast. Inside the factory, one localized `StorageView` cast names the validated `["namespace", key]` path and `byNamespace` index because the generic native table cannot resolve its own index/key generics. The native key AST inspection stays for the same reason: the native `EventRow` metadata has no convenient public key-kind API, so identity-string keys, encoded unions, and declared/composite keys are checked directly against the schema AST.

## Layer scope and memoization

`BrowserReplica.persistent` returns `Layer.fresh(persistentResource(...))`. A module-level ordinary layer has the same identity for every account, and a shared memo map keys layers by identity, so without a freshness boundary the first account's bound owner, projection service, and journal were served to every later account in the same registry. The fix puts the boundary inside the constructor, before the caller provides `Owner` and `ProjectionDatabase`: the feature's bound-owner derivation, projection service, lifecycle, locals, and handlers rebuild per build, while the externally provided owner, socket/protocol, and checked database remain memoized per account. No app caller needs a `Layer.fresh` workaround.

This was a real regression found by review. Real-root tests now mount Alice and Bob bookmarks and preferences in one registry and assert distinct control store IDs, distinct journals, distinct projection namespaces, and one protocol per account with one remote per vertical (2 protocol starts/stops, 4 remote starts/stops). A memo-map Note test proves a second build for Alice rebuilds the feature while the external owner and capability build once each, and that Bob's build gets its own. The pre-fix behaviour was observed directly: the old layer served the first account's bound store for the second (RED), while the fixed tree passes (GREEN). The shipped UI opened one account per registry, which masked the bug, so the tests exercise the generic root instead of the UI's current shape.

`persistentResource` and `BrowserReplica.layer` do not freshen the whole bound-owner subgraph, because that would duplicate externally provided dependencies. The scope contract is explicit: a caller that shares one bound-owner layer across resources or accounts adds its own freshness boundary or constructs a layer per bound resource, and the character family constructs per-character layers. Native Layer memo-map identity still applies to raw layers. Two independent ordinary builds for one account each build the feature's own services; the app's registered graph remains the single canonical graph, and external account dependencies stay shared.

## What stays low-level, and why

- `ProjectionMaterializer` and `ProjectionRuntime` remain the core implementation behind `ProjectionDefinition.build`. Their apply/read/rebuild protocol, revision CAS, progress table, and change stream are the part that must not be re-expressed per vertical.
- `BrowserReplica.layer` and `accountResource`/`bindOwner` remain the lower-level graph seam. The explicit `layerMemory` adapters use them with `replayAll`; they are test/oracle adapters, never a storage fallback.
- `test/persistent/harness.ts` owns the test-only native schema, fake IndexedDB seam, owner, replica build, and row inspection. That is boilerplate by nature: it exists so the feature file can stay feature-only.
- Specialized features still write their own `prepare`, bound-owner config, locals, and post-commit Yjs/directory behavior. That is domain logic, not shared machinery.
- `Mutation.journalOnlyHandler` is the feature-facing native write handler (it moved out of the in-memory projection module); the in-memory projection stays an adapter for tests and the cold oracle.

## Unchanged

Persisted journal, event, checkpoint, identity, and projection formats are unchanged, as are the native version 1 schema and its addresses. Native conflict resolution, CAS fencing, rebuild scope, and resource lifetimes are unchanged. No storage or sync dependency was added. The apply protocol is still full-journal: every apply reads and sorts the durable journal, reads the full progress set, and resolves conflicts against the full journal, so cold apply and rebuild remain quadratic in journal size in the worst case. The prior Chromium measurement in [`docs/persistent-projections.md`](docs/persistent-projections.md) §10 is prior provenance only; it was not re-run and supports no new performance claim.

## Verification

Post-fix worker logs are retained in the session temp directory under `opencode/ergonomics-final-validation/20261208T184613-postfix/`, including the first failure trace and its error context.

Baseline `b846a74` (PR 29) recorded 325 unit tests across 51 files, typecheck, gating lint, and build passing, `format:check` clean across 196 files, and Chromium single-worker E2E of 57 passed plus 1 production-only skip, 1 production offline shell, and 2 isolated pending-upload.

Final unit evidence on this tree: 342 tests across 54 files pass; `pnpm typecheck` exits 0; `pnpm lint` exits 0 with 490 warnings (23 in `src`, unchanged); `pnpm format:check` is clean across 194 files; `git diff --check` is clean; and `pnpm build` exits 0. An explicit `NODE_OPTIONS=--expose-gc` run of the account-runtime canonical-atom test reported 1 passed and 39 skipped. `pnpm lint:effect` is non-gating and exits 1 at exactly the `b846a74` baseline: 11 deliberate test errors, 18 warnings, and 48 messages — 77 diagnostics in both trees — with zero deltas and no new registration diagnostics.

Post-fix browser validation, Chromium single-worker only, ran twice with no code, timeout, or retry configuration changes. The full development run (APP_PORT 43811, workers 1, retries 0) reported 56 passed, 1 failed, and 1 production-only skip. The failure was a 15-second readiness timeout in the native per-test sync server fixture in `e2e/bookmarks-persistent.spec.ts` and its fixture, before the page or any product assertion; that run did not capture server logs, so whether the server crashed, never listened, or started slowly is unknown. A focused diagnostic run with capture passed in 5.6 seconds, and a full fresh rerun (APP_PORT 43822, workers 1, retries 0) passed 57 plus 1 production-only skip, 0 failed, in 7.7 minutes. The production offline reload (E2E_PROD=1, APP_PORT 43823) passed in 18.5 seconds with the server ready in 903 ms over 4 polls. No server was left running. Only the fixture-start classification is proven; the failure is not established as a product bug, a pre-existing flake, or environment-only. One intermittent unit failure also occurred before the memoization fix in a cross-tab-hint assertion; a focused five-run pass, per-file pass, and full repass followed, and the test body was unchanged, so it is recorded as undiagnosed rather than baseline.

The ordinary feature and its coverage are split across [`test/persistent/fixture.ts`](test/persistent/fixture.ts), [`harness.ts`](test/persistent/harness.ts), [`vertical.test.ts`](test/persistent/vertical.test.ts), [`capability.test.ts`](test/persistent/capability.test.ts), [`projection.test.ts`](test/persistent/projection.test.ts), [`test/replica-atom-registration.test.ts`](test/replica-atom-registration.test.ts), [`test/browser-replica-persistent.test.ts`](test/browser-replica-persistent.test.ts), and the real-root same-registry two-account test in [`test/account-runtime.test.ts`](test/account-runtime.test.ts). The capability suite covers missing-table and same-name different-schema rejection before the callback with no control rows written, an app-sized owner accepting narrow bookmark/preference subsets, lazy open and release, and last-wins-but-checked providers. The projection suite covers service identity by table literal plus row (a same-row sibling table cannot close the note service), same-table different-contract rejection on `get` and every accessor, and the captured decoding service. The constructor suite adds one-memo-map rebinding with shared external dependencies, a typed rejection kept out of the journal, locals that consume the projection service, and pure Layer `E`/`R` assertions for a custom lifecycle. The default no-volatile-replay assertion lives in [`test/bookmarks-projection-integration.test.ts`](test/bookmarks-projection-integration.test.ts): its warm bookmark test boots with `no volatile replay` and hydrates only from the projection.

Source was frozen across the browser runs; the core file hashes were identical before and after (`BrowserReplica.ts` `82f62048`, `Projection.ts` `ab738dd3`, `AccountProjection.ts` `d50eb572`, `ReplicaAtom.ts` `2cd183b3`, short hashes). Coverage remains Chromium single-worker only. Fresh-open `VersionTooNew` and `Blocked` are owner-unit evidence, not actual-UI evidence, and the parallel auth/identity-lock flakes remain known and unproven. There is no CI.

## Known limits

- Each replica still binds one resource; a vertical needs its own definition, descriptor, and policy, and the account root composes them.
- `persistent` freshens only the feature subgraph; `persistentResource` and `BrowserReplica.layer` keep native memo-map semantics, so a caller reusing one bound-owner layer across accounts must build per-account (or fresh) layers and register one canonical graph per account.
- The checked database proves declared tables; it does not prove the account scope or grant any access.
- A projection failure after a commit is visible on read and in the change stream; it is never a mutation rejection and never a journal rollback.
- There is no derived-schema migration, old-journal importer, automatic repair, or destructive discard. Reset is still a manual deletion of the derived `account-projection` database.
- Native EventLog decoding types still erase some tag-to-payload relationships, so descriptors keep localized assertions; authorization infrastructure failures remain defects, not permission denials.

## Where to read next

- [`README.md`](README.md#add-a-replicated-vertical) is the recipe for a new ordinary vertical.
- [`docs/persistent-projections.md`](docs/persistent-projections.md) is the architecture, persistence contract, recovery matrix, and prior measurement record.
- [`test/persistent/fixture.ts`](test/persistent/fixture.ts) and [`test/persistent/harness.ts`](test/persistent/harness.ts) are the feature and its separate test composition.
- [`src/character/CharacterReplica.ts`](src/character/CharacterReplica.ts) shows the specialized constructor over a custom-domain projection, with a lifecycle override, extra locals, and volatile replay.
- [`notes/`](notes) holds dated checkpoint evidence, not current API; follow the sources above when they disagree.
