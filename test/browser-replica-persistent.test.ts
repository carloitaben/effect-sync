import { describe, expect, expectTypeOf, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { Event, EventJournal } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import { AtomRegistry } from "effect/reactivity"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import type * as Atom from "effect/reactivity/Atom"
import * as Ref from "effect/Ref"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { ProjectionDatabase } from "../src/replication/browser/AccountProjection.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Definition from "../src/replication/Definition.ts"
import { replayOnly } from "../src/replication/JournalReplay.ts"
import * as Mutation from "../src/replication/Mutation.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import {
  NoteCompaction,
  NoteDefinition,
  NoteDescriptor,
  NoteHandlers,
  NoteProjection,
  NoteProjectionTable,
  NoteReplica,
  NoteRow,
  NoteStore,
  ReadNotes,
  WriteNote,
  notePayload,
} from "./persistent/fixture.ts"
import {
  NoteProjectionSchema,
  account,
  normalizedError,
  openOwner,
  openReplica,
  platformFor,
  uniqueDatabase,
  withSchema,
} from "./persistent/harness.ts"

const ownerOf = (
  journal: EventJournal.EventJournal["Service"],
): BrowserReplica.Owner["Service"] => ({
  userId: account,
  platform: platformFor(journal),
})

const withJournal = <A, E, R>(
  f: (journal: EventJournal.EventJournal["Service"]) => Effect.Effect<A, E, R>,
) => Effect.flatMap(EventJournal.makeMemory, f)

const settled = { suspendOnWaiting: true } as const

/** Waits for the first non-waiting success the predicate accepts. */
const awaitValue = <A, E>(
  registry: AtomRegistry.AtomRegistry,
  atom: Atom.Atom<AsyncResult.AsyncResult<A, E>>,
  accept: (value: A) => boolean,
) =>
  Effect.callback<A, E>((resume) => {
    let done = false
    let cancel = () => {}
    const settle = (result: AsyncResult.AsyncResult<A, E>) => {
      if (done || result._tag !== "Success" || !accept(result.value)) return
      done = true
      cancel()
      resume(Effect.succeed(result.value))
    }
    cancel = registry.subscribe(atom, settle)
    settle(registry.get(atom))
    return Effect.sync(cancel)
  })

describe("BrowserReplica.persistent ordinary composition", () => {
  it("requires the generic owner and checked database, and provides its own service", () => {
    type Services = Layer.Services<typeof NoteReplica>
    expectTypeOf<
      Extract<Services, BrowserReplica.Owner>
    >().toEqualTypeOf<BrowserReplica.Owner>()
    expectTypeOf<
      Extract<Services, ProjectionDatabase>
    >().toEqualTypeOf<ProjectionDatabase>()
    expectTypeOf<
      Extract<Services, BrowserReplica.BoundOwner>
    >().toEqualTypeOf<never>()
    // The feature's typed service is internal to the constructor; ordinary
    // callers never provide or require it.
    type NoteService = Context.Service.Identifier<typeof NoteProjection.service>
    expectTypeOf<Extract<Services, NoteService>>().toEqualTypeOf<never>()
  })

  it.effect(
    "writes journal-first and reads the durable projection without a custom runtime",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          const owner = yield* openOwner(uniqueDatabase("ordinary"))
          const { space, scope } = yield* openReplica(journal, owner.database)
          yield* space.mutate(
            WriteNote,
            NoteRow.set({ id: "note-1", text: "hello" }).payload,
          )
          expect(yield* journal.entries).toHaveLength(1)
          const rows = yield* space.query(ReadNotes, undefined)
          expect(rows.get("note-1")).toEqual({ id: "note-1", text: "hello" })
          yield* Scope.close(scope, Exit.void)
          yield* Scope.close(owner.scope, Exit.void)
        }),
      ),
  )

  it.effect(
    "activates a definition-bound Note graph that observes its persisted write",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          const owner = yield* openOwner(uniqueDatabase("atom"))
          const layer = NoteReplica.pipe(
            Layer.provide(
              Layer.succeed(BrowserReplica.Owner, ownerOf(journal)),
            ),
            Layer.provide(Layer.succeed(ProjectionDatabase, owner.database)),
          )
          const notes = ReplicaAtom.register(NoteDefinition, {
            key: Schema.String,
            spaceId: (storeAccount) => NoteStore.make(storeAccount),
            layer: () => layer,
          })
          const bound = notes.at(account)
          // Registration retains the graph and bound surface per canonical key.
          expect(notes.at(account)).toBe(bound)
          const query = bound.query(ReadNotes)(undefined)
          // Binding composes the same definition-scoped query family.
          expect(bound.query(ReadNotes)(undefined)).toBe(query)

          const registry = yield* Effect.acquireRelease(
            Effect.sync(() => AtomRegistry.make()),
            (registry) => Effect.sync(() => registry.dispose()),
          )
          const unmount = registry.mount(query)
          const initial = yield* AtomRegistry.getResult(
            registry,
            query,
            settled,
          )
          expect(initial.size).toBe(0)

          const write = bound.mutation(WriteNote)
          registry.set(
            write,
            NoteRow.set({ id: "note-1", text: "hello" }).payload,
          )
          const written = yield* AtomRegistry.getResult(
            registry,
            write,
            settled,
          )
          expect(written).toBeUndefined()

          // The mounted query re-runs when the committed projection changes.
          const rows = yield* awaitValue(registry, query, (value) =>
            value.has("note-1"),
          )
          expect(rows.get("note-1")).toEqual({ id: "note-1", text: "hello" })
          expect(yield* journal.entries).toHaveLength(1)

          unmount()
          yield* Scope.close(owner.scope, Exit.void)
        }),
      ),
  )
})

const noteRowsIn = (database: string, userId: string) =>
  withSchema(database, NoteProjectionSchema, (qb) =>
    qb
      .from(NoteProjectionTable.tableName)
      .select("byNamespace")
      .equals(NoteStore.make(userId)),
  )

/**
 * One memo map is shared by every runtime in one atom registry. An ordinary
 * vertical is a module constant, so its layer identity is the same for every
 * account; only the owner/capability layers differ per account.
 */
describe("BrowserReplica.persistent one memo map across accounts", () => {
  it.effect(
    "rebinds the ordinary layer per account while keeping each account's owner and capability shared",
    () =>
      Effect.gen(function* () {
        const aliceDatabase = uniqueDatabase("fresh-alice")
        const bobDatabase = uniqueDatabase("fresh-bob")
        const aliceOwner = yield* openOwner(aliceDatabase)
        const bobOwner = yield* openOwner(bobDatabase)
        const aliceJournal = yield* EventJournal.makeMemory
        const bobJournal = yield* EventJournal.makeMemory
        const counts = {
          owner: { alice: 0, bob: 0 },
          capability: { alice: 0, bob: 0 },
        }
        const journals = { alice: aliceJournal, bob: bobJournal }
        const capabilities = { alice: aliceOwner, bob: bobOwner }
        // Mirrors the composition root: the per-account dependency layers are
        // stable for one account and only the resource key differs.
        const dependencies = new Map<
          string,
          Layer.Layer<BrowserReplica.Owner | ProjectionDatabase>
        >()
        const dependenciesFor = (userId: "alice" | "bob") => {
          const existing = dependencies.get(userId)
          if (existing !== undefined) return existing
          const created = Layer.mergeAll(
            Layer.effect(
              BrowserReplica.Owner,
              Effect.sync(() => {
                counts.owner[userId] += 1
                return {
                  userId,
                  platform: platformFor(journals[userId]),
                }
              }),
            ),
            Layer.effect(
              ProjectionDatabase,
              Effect.sync(() => {
                counts.capability[userId] += 1
                return capabilities[userId].database
              }),
            ),
          )
          dependencies.set(userId, created)
          return created
        }

        const scope = yield* Scope.make()
        const memoMap = yield* Layer.makeMemoMap
        const build = (userId: "alice" | "bob") =>
          Layer.buildWithMemoMap(
            NoteReplica.pipe(Layer.provide(dependenciesFor(userId))),
            memoMap,
            scope,
          )

        const aliceFirst = yield* build("alice")
        // A second activation for the same account reuses the same external
        // owner and capability; only the vertical's own services rebuild.
        const aliceSecond = yield* build("alice")
        expect(counts).toEqual({
          owner: { alice: 1, bob: 0 },
          capability: { alice: 1, bob: 0 },
        })
        expect(
          String(Context.get(aliceFirst, BrowserReplica.Controls).storeId),
        ).toBe(String(NoteStore.make("alice")))
        expect(
          String(Context.get(aliceSecond, BrowserReplica.Controls).storeId),
        ).toBe(String(NoteStore.make("alice")))

        // The same module constant, provided with another account's
        // dependencies, binds that account instead of reusing the first.
        const bob = yield* build("bob")
        expect(String(Context.get(bob, BrowserReplica.Controls).storeId)).toBe(
          String(NoteStore.make("bob")),
        )
        expect(counts).toEqual({
          owner: { alice: 1, bob: 1 },
          capability: { alice: 1, bob: 1 },
        })

        const aliceSpace = yield* Context.get(
          aliceFirst,
          BrowserReplica.Service,
        ).space(NoteStore.make("alice"))
        const bobSpace = yield* Context.get(bob, BrowserReplica.Service).space(
          NoteStore.make("bob"),
        )

        yield* aliceSpace.mutate(WriteNote, notePayload("alice-note", "alice"))
        const aliceEntries = yield* aliceJournal.entries
        const bobEntries = yield* bobJournal.entries
        const bobRowsAfterAlice = yield* bobSpace.query(ReadNotes, undefined)
        expect(aliceEntries).toHaveLength(1)
        expect(bobEntries).toHaveLength(0)
        expect(bobRowsAfterAlice.size).toBe(0)

        yield* bobSpace.mutate(WriteNote, notePayload("bob-note", "bob"))
        const aliceEntriesAfterBob = yield* aliceJournal.entries
        const bobEntriesAfterBob = yield* bobJournal.entries
        const aliceRowsAfterBob = yield* aliceSpace.query(ReadNotes, undefined)
        const bobRowsAfterBob = yield* bobSpace.query(ReadNotes, undefined)
        expect(aliceEntriesAfterBob).toHaveLength(1)
        expect(bobEntriesAfterBob).toHaveLength(1)
        expect(aliceRowsAfterBob.get("bob-note")).toBeUndefined()
        expect(bobRowsAfterBob.get("bob-note")).toEqual({
          id: "bob-note",
          text: "bob",
        })
        // Each write materializes only into its own account's projection.
        const aliceProjectionRows = yield* noteRowsIn(aliceDatabase, "alice")
        const bobProjectionRows = yield* noteRowsIn(bobDatabase, "bob")
        const aliceRowsInBobDatabase = yield* noteRowsIn(bobDatabase, "alice")
        expect(aliceProjectionRows.map((row) => row.id)).toEqual(["alice-note"])
        expect(bobProjectionRows).toEqual([
          { namespace: NoteStore.make("bob"), id: "bob-note", text: "bob" },
        ])
        expect(aliceRowsInBobDatabase).toEqual([])

        yield* Scope.close(scope, Exit.void)
        yield* Scope.close(aliceOwner.scope, Exit.void)
        yield* Scope.close(bobOwner.scope, Exit.void)
      }),
  )
})

class Probe extends Context.Service<
  Probe,
  SubscriptionRef.SubscriptionRef<ReadonlyArray<string>>
>()("BrowserReplicaPersistentTest/Probe") {}

describe("BrowserReplica.persistentResource specialized composition", () => {
  const specialized = (
    ownerLayer: Layer.Layer<BrowserReplica.BoundOwner, never, never>,
  ) =>
    BrowserReplica.persistentResource(ownerLayer, NoteDefinition, {
      name: "persistent-notes-specialized",
      projection: NoteProjection,
      handlers: NoteHandlers,
      locals: Layer.empty,
    })

  const boundAccount = (
    ownerLayer: Layer.Layer<BrowserReplica.Owner, never, never>,
  ) =>
    BrowserReplica.accountResource(ownerLayer, {
      name: "persistent-notes-specialized",
      resource: NoteDescriptor.resource,
      compaction: NoteCompaction,
    })

  it("shares the persistent constructor's one account capability and lifecycle", () => {
    const layer = specialized(
      boundAccount(
        Layer.effect(
          BrowserReplica.Owner,
          Effect.succeed(ownerOf(Effect.runSync(EventJournal.makeMemory))),
        ),
      ),
    )
    expectTypeOf<
      Extract<Layer.Services<typeof layer>, ProjectionDatabase>
    >().toEqualTypeOf<ProjectionDatabase>()
    type NoteService = Context.Service.Identifier<typeof NoteProjection.service>
    expectTypeOf<
      Extract<Layer.Services<typeof layer>, NoteService>
    >().toEqualTypeOf<never>()
  })

  it.effect(
    "default lifecycle materializes after the journal commit and serves rows",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          const owner = yield* openOwner(uniqueDatabase("specialized-default"))
          const layer = specialized(
            boundAccount(Layer.succeed(BrowserReplica.Owner, ownerOf(journal))),
          )
          const context = yield* Layer.build(
            layer.pipe(
              Layer.provide(Layer.succeed(ProjectionDatabase, owner.database)),
            ),
          )
          const space = yield* Context.get(
            context,
            BrowserReplica.Service,
          ).space(NoteStore.make(account))
          yield* space.mutate(
            WriteNote,
            NoteRow.set({ id: "note-1", text: "hello" }).payload,
          )
          // The default afterWrite is the projection's materialization, so the
          // durable rows are already readable without another apply.
          const persisted = yield* NoteProjection.persisted.pipe(
            Effect.provide(context),
          )
          expect(persisted.map((row) => row.id)).toEqual(["note-1"])
          yield* Scope.close(owner.scope, Exit.void)
        }),
      ),
  )

  it.effect(
    "builds explicit locals and lets a custom lifecycle observe them",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          const owner = yield* openOwner(uniqueDatabase("specialized-locals"))
          const locals = Layer.effect(
            Probe,
            SubscriptionRef.make<ReadonlyArray<string>>([]),
          )
          const lifecycle = Layer.effect(
            Mutation.ClientLifecycle,
            Effect.map(Probe, (probe) => ({
              afterApply: (operation) =>
                SubscriptionRef.update(probe, (all) => [
                  ...all,
                  `apply:${operation}`,
                ]),
              afterWrite: (operation) =>
                SubscriptionRef.update(probe, (all) => [
                  ...all,
                  `write:${operation}`,
                ]),
            })),
          )
          const layer = BrowserReplica.persistentResource(
            boundAccount(Layer.succeed(BrowserReplica.Owner, ownerOf(journal))),
            NoteDefinition,
            {
              name: "persistent-notes-specialized",
              projection: NoteProjection,
              handlers: NoteHandlers,
              locals,
              lifecycle,
            },
          )
          const context = yield* Layer.build(
            layer.pipe(
              Layer.provide(Layer.succeed(ProjectionDatabase, owner.database)),
            ),
          )
          const probe = Context.get(context, Probe)
          const space = yield* Context.get(
            context,
            BrowserReplica.Service,
          ).space(NoteStore.make(account))
          yield* space.mutate(
            WriteNote,
            NoteRow.set({ id: "note-1", text: "hello" }).payload,
          )
          expect(yield* SubscriptionRef.get(probe)).toEqual([
            `apply:${WriteNote.name}`,
            `write:${WriteNote.name}`,
          ])
          yield* Scope.close(owner.scope, Exit.void)
        }),
      ),
  )

  it("closes a locals projection dependency and surfaces a lifecycle's typed channel", () => {
    class LocalProjection extends Context.Service<LocalProjection, string>()(
      "BrowserReplicaPersistentTest/LocalProjection",
    ) {}
    class LifecycleGate extends Context.Service<LifecycleGate, boolean>()(
      "BrowserReplicaPersistentTest/LifecycleGate",
    ) {}
    class LifecycleDenied extends Schema.TaggedError<
      LifecycleDenied,
      { readonly brand: unique symbol }
    >()("BrowserReplicaPersistentTest/LifecycleDenied", {}) {}
    // Locals may consume the projection service; the constructor provides it.
    const locals = Layer.effect(
      LocalProjection,
      Effect.map(NoteProjection.service, (service) => service.contract.table),
    )
    const lifecycle = Layer.effect(
      Mutation.ClientLifecycle,
      Effect.gen(function* () {
        const allowed = yield* LifecycleGate
        if (!allowed) return yield* new LifecycleDenied()
        return {
          afterApply: () => Effect.void,
          afterWrite: () => Effect.void,
        }
      }),
    )
    const layer = BrowserReplica.persistentResource(
      boundAccount(
        Layer.succeed(
          BrowserReplica.Owner,
          ownerOf(Effect.runSync(EventJournal.makeMemory)),
        ),
      ),
      NoteDefinition,
      {
        name: "persistent-notes-specialized",
        projection: NoteProjection,
        handlers: NoteHandlers,
        locals,
        lifecycle,
      },
    )
    type ProjectionTag = Context.Service.Identifier<
      typeof NoteProjection.service
    >
    // The projection requirement is internal to the constructor, and a local's
    // own output is not a requirement of the layer.
    expectTypeOf<
      Extract<Layer.Services<typeof layer>, ProjectionTag>
    >().toEqualTypeOf<never>()
    expectTypeOf<
      Extract<Layer.Services<typeof layer>, LocalProjection>
    >().toEqualTypeOf<never>()
    // The custom lifecycle's own requirement and typed build failure stay in
    // the layer's channels.
    expectTypeOf<
      Extract<Layer.Services<typeof layer>, LifecycleGate>
    >().toEqualTypeOf<LifecycleGate>()
    expectTypeOf<
      Extract<Layer.Error<typeof layer>, LifecycleDenied>
    >().toEqualTypeOf<LifecycleDenied>()
  })

  it.effect("builds locals after the projection service is available", () =>
    withJournal((journal) =>
      Effect.gen(function* () {
        const owner = yield* openOwner(
          uniqueDatabase("specialized-projection-locals"),
        )
        class LocalProjectionTable extends Context.Service<
          LocalProjectionTable,
          string
        >()("BrowserReplicaPersistentTest/LocalProjectionTable") {}
        const locals = Layer.effect(
          LocalProjectionTable,
          Effect.map(
            NoteProjection.service,
            (service) => service.contract.table,
          ),
        )
        const layer = BrowserReplica.persistentResource(
          boundAccount(Layer.succeed(BrowserReplica.Owner, ownerOf(journal))),
          NoteDefinition,
          {
            name: "persistent-notes-specialized",
            projection: NoteProjection,
            handlers: NoteHandlers,
            locals,
          },
        )
        const context = yield* Layer.build(
          layer.pipe(
            Layer.provide(Layer.succeed(ProjectionDatabase, owner.database)),
          ),
        )
        expect(Context.get(context, LocalProjectionTable)).toBe(
          NoteProjectionTable.tableName,
        )
        yield* Scope.close(owner.scope, Exit.void)
      }),
    ),
  )

  it.effect(
    "explicit replay selection is installed on the native replica",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          const owner = yield* openOwner(uniqueDatabase("specialized-replay"))
          const layer = BrowserReplica.persistentResource(
            boundAccount(Layer.succeed(BrowserReplica.Owner, ownerOf(journal))),
            NoteDefinition,
            {
              name: "persistent-notes-specialized",
              projection: NoteProjection,
              handlers: NoteHandlers,
              locals: Layer.empty,
              replay: replayOnly([WriteNote.name]),
            },
          )
          const context = yield* Layer.build(
            layer.pipe(
              Layer.provide(Layer.succeed(ProjectionDatabase, owner.database)),
            ),
          )
          const diagnostics = yield* Context.get(
            context,
            BrowserReplica.Controls,
          ).diagnostics
          const boot = diagnostics.recentEvents.find(
            (event) => event.event === "boot",
          )
          expect(boot?.summary).toContain(`replaying ${WriteNote.name} only`)
          yield* Scope.close(owner.scope, Exit.void)
        }),
      ),
  )
})

/** The fixture row event declares no rejection; this local probe declares one. */
class NoteWriteRejected extends Schema.TaggedError<
  NoteWriteRejected,
  { readonly brand: unique symbol }
>()("NoteWriteRejected", {}) {}

const RejectNoteEvent = Event.make({
  tag: "RejectNote.v1",
  primaryKey: () => "rejected",
  payload: Schema.String,
  success: Schema.Void,
  error: NoteWriteRejected,
})
const RejectNote = Mutation.make(RejectNoteEvent.tag, {
  version: 1,
  event: RejectNoteEvent,
})

/**
 * The rejection probe is declared on the fixture's own note resource so the
 * accepted write is the ordinary `WriteNote` path. A rejected mutation never
 * reaches the journal, so the descriptor's events/compaction stay unchanged.
 */
const RejectionDefinition = Definition.make({
  version: 1,
  models: [],
  mutations: [WriteNote, RejectNote],
  queries: [ReadNotes],
})

const RejectionHandlers = Layer.merge(
  NoteHandlers,
  RejectNote.toLayer(() => Effect.fail(new NoteWriteRejected())),
)

describe("BrowserReplica.persistent rejection", () => {
  it("types the declared rejection locally", () => {
    expectTypeOf<
      Mutation.Rejection<typeof RejectNote>
    >().toEqualTypeOf<NoteWriteRejected>()
  })

  it.effect(
    "keeps a typed rejection out of the journal and materialization, then commits the next write",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          const owner = yield* openOwner(uniqueDatabase("rejected"))
          const layer = BrowserReplica.persistent(RejectionDefinition, {
            name: "persistent-rejected",
            descriptor: NoteDescriptor,
            projection: NoteProjection,
            handlers: RejectionHandlers,
            compaction: NoteCompaction,
          })
          const context = yield* Layer.build(
            layer.pipe(
              Layer.provide(
                Layer.succeed(BrowserReplica.Owner, ownerOf(journal)),
              ),
              Layer.provide(Layer.succeed(ProjectionDatabase, owner.database)),
            ),
          )
          const space = yield* Context.get(
            context,
            BrowserReplica.Service,
          ).space(NoteStore.make(account))

          // Persisted reads must reject before the initial apply establishes
          // readiness. Apply-first reads then initialize the empty projection.
          const uninitialized = yield* NoteProjection.persisted.pipe(
            Effect.provide(context),
            Effect.exit,
          )
          expect(Exit.isFailure(uninitialized)).toBe(true)
          const initial = yield* NoteProjection.all.pipe(
            Effect.provide(context),
          )
          expect(initial).toEqual([])

          // Subscribe only after initialization; the empty projection emitted
          // no change, so the rejected mutation remains emission-free.
          const changes = yield* Ref.make(0)
          const mounted = yield* Deferred.make<void>()
          const materialized = yield* Deferred.make<void>()
          yield* Effect.forkScoped(
            NoteProjection.changes.pipe(
              Stream.runForEach(() =>
                Effect.gen(function* () {
                  const count = yield* Ref.updateAndGet(
                    changes,
                    (seen) => seen + 1,
                  )
                  if (count === 1) yield* Deferred.succeed(mounted, undefined)
                  if (count === 2)
                    yield* Deferred.succeed(materialized, undefined)
                }),
              ),
              Effect.provide(context),
            ),
          )
          yield* Deferred.await(mounted)

          const rejected = yield* space
            .mutate(RejectNote, "denied")
            .pipe(Effect.exit)
          expect(normalizedError(rejected)).toBeInstanceOf(NoteWriteRejected)
          // No durable entry, no materialization of one, no projection change.
          const durableAfterRejection = yield* journal.entries
          expect(durableAfterRejection).toEqual([])
          const persistedAfterRejection = yield* NoteProjection.persisted.pipe(
            Effect.provide(context),
          )
          expect(persistedAfterRejection).toEqual([])
          const emissionsAfterRejection = yield* Ref.get(changes)
          expect(emissionsAfterRejection).toBe(1)

          yield* space.mutate(
            WriteNote,
            NoteRow.set({ id: "note-1", text: "hello" }).payload,
          )
          // The accepted write commits durably, materializes, and publishes.
          yield* Deferred.await(materialized)
          const durable = yield* journal.entries
          expect(durable).toHaveLength(1)
          const persisted = yield* NoteProjection.persisted.pipe(
            Effect.provide(context),
          )
          expect(persisted.map((row) => row.id)).toEqual(["note-1"])
          const rows = yield* space.query(ReadNotes, undefined)
          expect(rows.get("note-1")).toEqual({ id: "note-1", text: "hello" })
          const emissions = yield* Ref.get(changes)
          expect(emissions).toBe(2)

          yield* Scope.close(owner.scope, Exit.void)
        }),
      ),
  )
})
