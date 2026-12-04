# Composable replication refactor

## 1. Scope and comparison points

The original comparison base is `706a432d15e3ec37eebcd3d727eb537f287be8fa`. Character and preferences each owned journal startup, replay and sync lifecycle; the account runtime shared activation, and central server dispatch knew the store types. Outfits were added as a child model within the character store, and private bookmarks as a separate account store.

The Layer API migration starts from `a5e603c` (Yjs backlog and cold-replay compaction). Character, preferences, and bookmarks now all use the operation/Layer API; none needs the old feature activation bridge. The app remains a fresh-state local demo. Existing-client compatibility, old local journal migration, and preservation of old pending events are not promised.

## 2. Prior art and engine boundary

- **Effect RPC / HttpApi:** Borrowed typed contracts, handler `.toLayer` implementations, and native Layer composition.
- **effect-local (`4ad70672`):** Borrowed `Model`/`Mutation`/`Query`/`Definition`, owner-supplied runtime resources, and the separation between feature declarations and app lifecycle. Here `Mutation.make(name, { version, event })` wraps a native event to preserve tag, payload, primary key, success, and error semantics. The browser owner supplies a native journal and protocol through the platform, not browser SQL. Each Layer and Atom graph binds one resource; several graphs sharing transport do not form a multi-resource graph.
- **LiveStore / Replicache:** Materialized projections and pending/reconciliation semantics informed the design, but neither engine was adopted. There is no logical optimistic mutation queue, replay/rebase engine, or canonical accepted-state model from those systems.

Native Effect 4.1.5 EventLog and `EventJournal` still own replication and durable history. `EventRow` keeps field-level LWW; Yjs owns document merging. The definition version is metadata, not a promise of schema evolution, encrypted synchronization, or ephemeral replicas.

## 3. Implemented architecture

```text
typed models, native events, queries ──▶ Definition
                                         │
account Owner + resource config ───────▶ BrowserReplica.layer
                                         └─ ReplicaAtom.make ─▶ read-only queries / commands

browser-safe contract map ─────────────▶ ApplicationDefinition ─▶ native wire schema
resource policies + mutation handlers ─▶ ServerStore.layer / SyncServer.layer
storage + WebSocket protocol ──────────▶ server root
```

- **Declarations and implementations:** `Definition.make` groups typed models, event-backed mutations, and queries. Feature `.toLayer` implementations use ordinary Effect and native EventRow handlers. `RowProjection` is only a keyed in-memory projection. The implementation Layers infer typed errors and requirements; callers close requirements with `Layer.provide`, not hand-written service inventories.
- **Browser and account:** `ReplicaRuntime.ts` supplies the account `BrowserReplica.Owner` Layer with platform, identity scope, and shared transport state. A feature binds its resource, store key, and compaction/sync policy; `BrowserReplica.layer` invokes the internal `Replica.openLog` lifecycle with native handlers. Browser identity startup requires Web Locks. Physical journal addresses are scoped by server/account and are distinct from native store IDs. Resolve once before scheduling discard; startup consumes the flag, while the directory's read-only journal path does not.
- **Atoms:** `ReplicaAtom.make` builds one scoped runtime for one bound store. Query Atoms read typed projection operations on invalidation. Concurrent command fibers hold that runtime until their native write finishes, including when activation is still in progress. The account graph family retains the graph while its runtime is reachable; the character graph also retains the root for directory binding. There are no writable query copies or per-query forwarding fibers. Character, preferences, and bookmarks use the graph directly or through their app adapters.
- **Character scope and lock order:** Typed scalar and outfit queries expose projected data. The live Y.Doc, bridge diagnostics, and one-time bootstrap stay local to the character adapter, not in the replicated operation API. The scalar handler enters replay serialization before taking the initialization permit (`test/character-replay-deadlock.test.ts`). Only the trusted directory binding can seed an uninitialized projection from a known snapshot or durable overlay; a replayed remove is not bootstrap permission. Directory scalar commit observation happens after durable write success, not on dispatch or remote/replayed writes.
- **Replay and pending:** `JournalReplay` restores and catches up using the journal, with an applied-entry set. Cross-tab messages are invalidation hints, not event payloads. Pending inspection uses `withRemoteUncommited` plus a private failure sentinel so it does not advance upload acknowledgment.
- **Server composition:** `ApplicationReplicaContracts` is the browser-safe map of definitions and descriptors. `ApplicationDefinition` derives the mutation inventory and `src/EventLog.ts` derives the native application wire schema. `ApplicationReplicaServer.ts` binds resource policy and compaction, then provides `ServerHandlers` to the direct `ServerStore.layer` and WebSocket `SyncServer.layer` compositions. `Server.ts` provides storage and `SyncServer.layerProtocolWebSocket`, and serves the HTTP root used by `main.ts`.
- **Server checks and policy:** Startup checks that descriptor events agree with declared mutation events on tags, payloads, native keys, success, and error, and that the native registry contains each declared event's matching handler. Routing denies unknown or ambiguous stores. `ReplicaDescriptor.make` derives decoding and native key validation from native event metadata; the optional `{ entry, event, resourceKey }` callback handles resource-specific membership. `SyncAuthorization.ts` resolves the principal and records rejections; feature policy owns access decisions. Character/outfit SQL handlers share the log transaction. Preferences and bookmarks are journal-only, and bookmark policy checks account ownership without looking up the referenced character.

## 4. Adding a feature

Use the [README bookmarks recipe](README.md#add-a-replicated-vertical) for exact call sites. Declare the model (`Model.make`), native `EventRow`, mutation (`Mutation.make(BookmarkRow.tag, { version: 1, event: BookmarkRow })`), query (`Query.make`), and definition (`Definition.make`). Implement `.toLayer` handlers, bind the browser owner and provide the client Layers, create the Atom graph, and add the app contract, resource policy, and server handler Layer. The actual examples are [`Bookmarks.ts`](src/bookmarks/Bookmarks.ts), [`BookmarkHandlers.ts`](src/bookmarks/BookmarkHandlers.ts), [`BookmarksReplica.ts`](src/bookmarks/BookmarksReplica.ts), [`ReplicaRuntime.ts`](src/sync/ReplicaRuntime.ts), [`BookmarksServer.ts`](src/bookmarks/BookmarksServer.ts), and [`ApplicationReplicaServer.ts`](src/server/ApplicationReplicaServer.ts).

For a model that belongs to a character, follow `OutfitRow` instead. Its composite key `{ characterId, id }` is immutable row identity. Declare the model/native event/operation, update the character descriptor's membership check, implement client handlers and queries, register native row compaction, and extend the server handler. `CharacterRuntime` exposes typed scalar and outfit query Atoms plus `writeCharacter`/`writeOutfit`; callers pass native `CharacterRow` or `OutfitRow` payloads. If a feature needs a SQL projection, add the Drizzle schema/migration and `SqlSchema` handlers explicitly: event schemas do not mirror themselves into SQL.

The same approach gives a small server root: `ServerHandlers.ts` merges feature `.toLayer` implementations, and the application server provides them to native store/RPC Layers. Handler construction and schema codec dependencies remain visible in Layer `E`/`R`. [`test/replica-server.test.ts`](test/replica-server.test.ts) checks missing handler requirements, server provision of a serviceful payload decoder, and native key authorization. Startup validation is separate from type inference: a declaration's tags and descriptors must also match the registry actually built.

## 5. Before and after

The original baseline counts are historical `wc -l` results from the comparison commit. The current column describes ownership, not a claim that the migration reduced total lines or eliminated work.

| Concern               | Original base                                              | Current ownership                                                                                                             |
| --------------------- | ---------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| Character lifecycle   | `src/sync/CharacterReplica.ts`: 765 lines                  | Shared Layer/lifecycle; character-specific handlers, bootstrap, Yjs and runtime adapter remain.                               |
| Preferences           | `src/sync/PreferencesReplica.ts`: 258 lines                | Definition and scoped projection handlers, a small browser Layer, and account-graph queries and commands.                     |
| Account activation    | `src/sync/ReplicaRuntime.ts`: 298 lines                    | One account owner/transport; separate active resource graphs and read-only directory wiring.                                  |
| Replay and status     | Per-replica concerns                                       | Shared journal restore/catch-up, platform addressing, status, and pending inspection.                                         |
| Server routing        | `src/server/SyncAuthorization.ts`: 354-line closed routing | Native schema derived from app contracts; strict descriptor/registry checks and typed handlers; domain policy stays separate. |
| SQL projection        | `src/server/ServerHandlers.ts`: 115 lines                  | Character/outfit handlers materialize within the EventLog transaction; bookmarks and preferences need no SQL projection.      |
| Outfits and bookmarks | Absent                                                     | A child model in an existing store and an independent account store, respectively.                                            |

Separate source files account for relocated concerns, not free complexity: `BrowserReplica`, `ReplicaAtom`, `ServerStore` and `SyncServer` add shared orchestration; domain projections, operation handlers, feature policies and UI still need to exist.

## 6. Correctness, compatibility and known limits

- The native EventLog journal is the durable browser record; replay builds the in-memory projection. The server's complete directory snapshot is membership authority, not a filtered query or the local overlay. Offline clients cannot learn remote revocation until refresh.
- Rejected uploads stay locally applied and pending and can block subsequent writes in their store. There is no rollback or rebase. Connection/pending status is diagnostic, not a pull-freshness guarantee.
- Native EventRow compaction filters shadowed edits from incoming batches and subscriber backlogs. The separate Yjs policy merges contiguous document updates in the ordinary unencrypted SQL server subscriber backlog and in a temporary local cold-replay view, not in remote-history compaction. Cold replay marks original IDs only after successful replay. Both leave stored history intact; the cold view does not change pending entries. Neither reduces journal reads/scans or promises lower payload bytes for all workloads.
- The bridge retries typed storage failures in order with capped backoff (maximum delay 10 seconds); defects stay observable. The two-second shutdown budget depends on an interruptible writer. Forced process/tab closure may lose work that is not yet durable.
- The physical local journal namespace changed during the original refactor; no migration of old local journals, pending writes, or persistence formats was implemented or validated. Versioned native tags alone do not establish compatibility.
- Missed cross-tab hints recover on a later hint or wake. This is not exhaustive proof for arbitrary schedules, out-of-order histories or combinations with compaction. Unsupported Web Locks behavior fails explicitly but has not been verified in a real browser.

## 7. Feature implementation cost

**Outfits:** model schema, composite-key EventRow/mutation, character projection and query, membership check, SQL projection and migration, UI, and tests. The character Layer already owns identity, transport, replay and Yjs; a child model does not need another owner, journal, or app server registration. Outfit-specific behavior is mixed into character files, so file sizes cannot isolate its exact implementation cost.

**Bookmarks:** declarations and descriptor, typed projection/handler Layers, owner binding, journal-only server handler, and UI/tests. Root integration adds the contract pair, the policy binding, a handler to the merged Layer and the account graph's views/commands. No browser database engine, SQL projection, or server migration is needed. A separate store still requires policy, identity/journal configuration, UI, and tests; it is not just a new table.

The features and framework originally evolved together. The meaningful distinction is where a similar feature now needs changes: domain files and explicit application composition, not shared replay, transport, status, or decoder internals.

## 8. Tests and validation evidence

These are separate epochs. Historical test results do not establish full-suite verification of the Layer migration.

- **Original comparison base (`706a432d`):** typecheck; 91 unit tests / 18 files; lint with existing warnings; format check (92 files); build with existing bundle-size, module-level `use client`, and `debugName` warnings. No E2E run.
- **Earlier refactor:** 133 unit tests / 31 files, typecheck, lint (317 warnings), formatting, and build passed; development E2E passed 34 and skipped 1 production-only case, and isolated production offline-shell passed 1. A later pre-completion run passed typecheck and 138 unit tests; its focused runs passed 19 core, 45 and 36 frontend, 26 server, and 41 core harness tests.
- **Compaction baseline (`a5e603c`, before the Layer migration):** 153 unit tests / 35 files; focused compaction 21 tests / 5 files; 39 focused server/startup/security tests in the preceding composition work. Typecheck, lint with advisory warnings, format check, `git diff --check`, and build passed (chunk-size, bundler-directive and debug-name warnings).
- **Historical browser caveat:** the original parallel dev run passed 33 tests, skipped 1, and had 1 unexplained identity-lock login timeout. A focused identity-lock run passed. A diagnostic full dev run passed 34 and skipped 1 production-only offline-shell case; isolated production offline-shell passed 1. The timeout was not reproduced or shown fixed. The full browser suite exercised the read-only journal probe; these runs did not exercise the Layer migration.
- **Historical independent review and regression evidence:** the deadlock, platform-address, and journal-only handler fixes were reviewed clear. A native journal gate reproduced the deadlock with the old ordering and passed with the fix; it does not prove all histories or schedules. Journal-only handling preserved native validation, separate from authorization and resource checks.
- **Final app verification:** `NODE_OPTIONS=--expose-gc pnpm test` passed 194 tests / 39 files. `pnpm typecheck`, `pnpm lint`, `pnpm format:check`, `git diff --check`, and `pnpm build` passed; lint/build had advisory warnings.
- **Final browser verification:** after the lifecycle and replay fixes, the default parallel development run passed 34 and skipped 1 production-only case; isolated production offline-shell passed 1. Earlier Layer-migration browser verification had an unexplained fixture-server readiness timeout in the collaboration test; a focused run passed, and concurrent startup probes succeeded 10/10 in under three seconds. A separate earlier compaction run had an unexplained identity-lock login timeout. Neither timeout was shown fixed. Opt-in fixture diagnostics preserve startup evidence without changing the readiness deadline. Artifacts for the latest runs are `astra-fixes-dev` and `astra-fixes-prod` in the approved temporary artifact directory.
- **Review follow-up:** all PR 13 review threads are resolved. Service shapes are inferred where appropriate, the character persistence mapper handles database and schema failures without a generic type guard, and the replica layer type is inferred. The descriptor's localized assertions remain intentionally.
- **Post-review verification:** `pnpm test` passed 194 tests / 39 files and `pnpm typecheck` passed after the review fixes. Build and E2E have not been rerun since those fixes.
- **Test boundaries:** Vitest uses the real native log with substituted platform storage/transport where configured. Playwright uses isolated SQLite files and independent contexts. A synthetic DOM focus event checks the actual listener/replay path, not OS-level focus/visibility dispatch. Tests do not guarantee durability after forced process closure.

## 9. Remaining technical debt and upstream opportunities

- **Native authorization error channel:** SQL and codec infrastructure failures in the authorization adapter still become defects at the native authorization boundary rather than typed native errors or permission denials. Effect 4.2.0 has the same narrow authorization error contract; no dependency patch was made.
- **Pinned decoder types:** native heterogeneous event lookup and `EventGroup.ServicesServer` do not express the tag-to-payload relationship or prove its decoder requirements internally. `ReplicaDescriptor.ts` retains localized assertions; the private existing `R`/tagged-payload assertions still expose a pinned native alias gap. Contextual validation guards remain; schema-only semantics were not substituted.
- **Replay and pending:** full journal reads/sorts, lifetime applied-entry tracking, and the checkpoint sentinel remain. Useful native seams would be bounded replay/catch-up and read-only pending inspection.
- **Rejection and freshness:** permanent rejections need a product rollback or explicit discard strategy; diagnostics do not prove a full remote pull.
- **Retention and selective sync:** no physical pruning, global retention, persistent local SQL projection, or selective sync. The directory can inspect cached journals without opening every replica.
- **Account lifecycle:** multi-tab race coverage is not exhaustive. A possible initiating/current-account mutation race in `src/auth/State.ts` remains unconfirmed and was not changed by this migration.
- **Upstream stability:** `effect/eventlog` is unstable; app-level adapters isolate some use, not the upstream risk.

## 10. Assessment

The migration changes composition, not replication semantics. A new vertical has one declaration bundle and typed client/server implementations, with app-level policy and lifecycle supplied as Layers. All three current verticals use that path. The most useful simplification is compiler-visible handler and provider requirements without feature-specific activation machinery; model conflict behavior, authorization, projections and UI still belong to each feature. Final unit/static/build checks passed. Browser verification passed on diagnostic rerun and isolated production offline-shell, but the earlier unexplained parallel identity-lock timeout remains a caveat, not a resolved issue.
