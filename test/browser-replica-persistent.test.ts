import { describe, expect, expectTypeOf, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { Event, EventJournal, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as PubSub from "effect/PubSub"
import { AtomRegistry } from "effect/reactivity"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import type * as Atom from "effect/reactivity/Atom"
import * as Ref from "effect/Ref"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import type { AccountProjection } from "../src/replication/browser/AccountProjection.ts"
import {
  makeAccountProjection,
  ProjectionDatabase,
} from "../src/replication/browser/AccountProjection.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Definition from "../src/replication/Definition.ts"
import { replayOnly } from "../src/replication/JournalReplay.ts"
import * as Mutation from "../src/replication/Mutation.ts"
import type { MaterializationResult } from "../src/replication/projection/ProjectionMaterializer.ts"
import type { ProjectionRuntimeFailure } from "../src/replication/projection/ProjectionRuntime.ts"
import * as Query from "../src/replication/Query.ts"
import * as Replica from "../src/replication/Replica.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import { prefixedStore } from "../src/replication/ReplicaDescriptor.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"
import {
  fakeIndexedDb,
  NoteDefinition,
  NoteProjectionSchema,
  NoteProjectionVersion,
  NoteReplica,
  NoteRow,
  NoteStore,
  ReadNotes,
  uniqueDatabase,
  WriteNote,
} from "./persistent/fixture.ts"

class ProbeError extends Schema.TaggedError<
  ProbeError,
  { readonly brand: unique symbol }
>()("PersistentProbeError", {}) {}

const ChangedEvent = Event.make({
  tag: "PersistentChanged.v1",
  primaryKey: () => "one",
  payload: Schema.String,
  success: Schema.String,
  error: ProbeError,
})
const Changed = Mutation.make(ChangedEvent.tag, {
  version: 1,
  event: ChangedEvent,
})
const ReadSnapshot = Query.make("ReadSnapshot", {
  success: Schema.Array(Schema.String),
})
const TestDefinition = Definition.make({
  version: 1,
  models: [],
  mutations: [Changed],
  queries: [ReadSnapshot],
})

const TestStore = prefixedStore("persistent-constructor")
const compaction = Layer.empty

/** Typed projection capability required by the test runtime layer. */
class Capability extends Context.Service<Capability, string>()(
  "PersistentConstructorTest/Capability",
) {}

class RuntimeUnavailable extends Schema.TaggedError<
  RuntimeUnavailable,
  { readonly brand: unique symbol }
>()("PersistentRuntimeUnavailable", {}) {}

/** A custom lifecycle's own root-supplied capability. */
class LifecyclePermission extends Context.Service<
  LifecyclePermission,
  boolean
>()("PersistentConstructorTest/LifecyclePermission") {}

/** A custom lifecycle's own build failure. */
class LifecycleUnavailable extends Schema.TaggedError<
  LifecycleUnavailable,
  { readonly brand: unique symbol }
>()("PersistentLifecycleUnavailable", {}) {}

/**
 * The domain's typed runtime service tag; `BrowserReplica.persistent` owns
 * providing it to handlers, queries and locals.
 */
class NoteRuntime extends Context.Service<
  NoteRuntime,
  {
    readonly rebuild: Effect.Effect<
      MaterializationResult,
      ProjectionRuntimeFailure
    >
    readonly all: Effect.Effect<ReadonlyArray<string>, ProjectionRuntimeFailure>
    readonly persisted: Effect.Effect<
      ReadonlyArray<string>,
      ProjectionRuntimeFailure
    >
    readonly changes: Stream.Stream<void>
    readonly afterWrite: Effect.Effect<void>
  }
>()("PersistentConstructorTest/NoteRuntime") {}

const result: MaterializationResult = {
  revision: 1,
  appliedEntries: 0,
  changedRows: 0,
  rebuilt: false,
}

const runtimeShape = (options?: {
  readonly rows?: ReadonlyArray<string>
  readonly changes?: Stream.Stream<void>
  readonly afterWrite?: Effect.Effect<void>
}): NoteRuntime["Service"] => ({
  rebuild: Effect.succeed({ ...result, rebuilt: true }),
  all: Effect.succeed(options?.rows ?? []),
  persisted: Effect.succeed(options?.rows ?? []),
  changes: options?.changes ?? Stream.empty,
  afterWrite: options?.afterWrite ?? Effect.void,
})

const projectionOwner: AccountProjection<typeof NoteProjectionVersion> = {
  name: "constructor-test-projection",
  session: Effect.succeed({ _tag: "Open", databaseVersion: 1 }),
  sessionChanges: Stream.empty,
  acquire: Effect.die("unused constructor test projection"),
  use: () => Effect.die("unused constructor test projection"),
}

const projectionLayer = Layer.succeed(
  ProjectionDatabase<typeof NoteProjectionVersion>(),
  projectionOwner,
)

const runtimeFor = (shape: NoteRuntime["Service"]) => ({
  service: NoteRuntime,
  make: ({
    owner,
  }: {
    readonly account: string
    readonly owner: AccountProjection<typeof NoteProjectionVersion>
    readonly platform: ReplicaPlatform
  }) => {
    void owner
    return Effect.succeed(shape)
  },
})

/**
 * Runtime layer typed like a real projection vertical: it requires an explicit
 * capability and can fail with a typed runtime error. No optional owner field.
 */
const capabilityMake =
  (shape: NoteRuntime["Service"]) =>
  ({
    owner,
  }: {
    readonly account: string
    readonly owner: AccountProjection<typeof NoteProjectionVersion>
    readonly platform: ReplicaPlatform
  }) =>
    Effect.gen(function* () {
      void owner
      const capability = yield* Capability
      if (capability === "") return yield* new RuntimeUnavailable()
      return shape
    })

const ownerOf = (
  journal: EventJournal.EventJournal["Service"],
): BrowserReplica.Owner["Service"] => ({
  userId: "alice",
  platform: {
    resolveAddress: replicaAddressForDatabase,
    journal: () => Layer.succeed(EventJournal.EventJournal, journal),
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    registerIdentity: () => Effect.void,
    withIdentityLock: (_id, effect) => effect,
    persistent: KeyValueStore.layerMemory,
    session: KeyValueStore.layerMemory,
    recoveryHints: Stream.empty,
  } satisfies ReplicaPlatform,
})

const ownerLayer = (journal: EventJournal.EventJournal["Service"]) =>
  BrowserReplica.bindOwner(
    Layer.succeed(BrowserReplica.Owner, ownerOf(journal)),
    (userId) => ({
      resource: TestStore,
      resourceKey: userId,
      identityStorageKey: `${TestStore.journalDatabase(userId)}-identity`,
      compaction,
      syncPolicy: { _tag: "AlwaysOnline" },
    }),
  )

const persistentLayer = (
  journal: EventJournal.EventJournal["Service"],
  options: {
    readonly shape: NoteRuntime["Service"]
    readonly replay?: Replica.ReplaySelection
    readonly lifecycle?: Layer.Layer<Mutation.ClientLifecycle>
    readonly onApply?: (payload: string) => void
  },
) =>
  BrowserReplica.persistent(ownerLayer(journal), {
    name: "persistent-constructor",
    definition: TestDefinition,
    runtime: {
      service: NoteRuntime,
      make: runtimeFor(options.shape).make,
    },
    handlers: Layer.merge(
      Changed.toLayer(({ payload }) =>
        Effect.sync(() => {
          options.onApply?.(payload)
          return payload
        }),
      ),
      ReadSnapshot.toLayer(
        Effect.map(
          NoteRuntime,
          (runtime) => () => runtime.all.pipe(Effect.orDie),
        ),
      ),
    ),
    locals: Layer.empty,
    ...(options.lifecycle === undefined
      ? {}
      : { lifecycle: options.lifecycle }),
    ...(options.replay === undefined ? {} : { replay: options.replay }),
  })

const encode = Schema.encodeSync(SchemaBinary.toCodec(Changed.payloadSchema))

const seed = (journal: EventJournal.EventJournal["Service"], payload: string) =>
  journal.writeMany({
    entries: [
      {
        event: Changed.name,
        primaryKey: "one",
        payload: encode(payload),
      },
    ],
    effect: () => Effect.void,
  })

const withJournal = <A, E, R>(
  f: (journal: EventJournal.EventJournal["Service"]) => Effect.Effect<A, E, R>,
) => Effect.flatMap(EventJournal.makeMemory, f)

const spaceOf = (context: Context.Context<any>) =>
  Context.get(context, BrowserReplica.Service).space(
    Context.get(context, BrowserReplica.Controls).storeId,
  )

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

describe("BrowserReplica.persistent composition", () => {
  it.effect(
    "awaits projection materialization only after the journal commit",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          const trace: Array<string> = []
          let committedAtMaterialization = -1
          const layer = persistentLayer(journal, {
            shape: runtimeShape({
              rows: ["projected"],
              afterWrite: Effect.gen(function* () {
                committedAtMaterialization = (yield* journal.entries.pipe(
                  Effect.orDie,
                )).length
                trace.push("materialize")
              }),
            }),
            onApply: () => trace.push("apply"),
          })
          const scope = yield* Scope.make()
          const context = yield* Layer.buildWithScope(
            layer.pipe(Layer.provide(projectionLayer)),
            scope,
          )
          const space = yield* spaceOf(context)
          const value = yield* space.mutate(Changed, "written")
          expect(value).toBe("written")
          // Journal-first: the durable entry exists before materialization and
          // `afterApply` never materializes.
          expect(trace).toEqual(["apply", "materialize"])
          expect(committedAtMaterialization).toBe(1)
          expect(yield* journal.entries).toHaveLength(1)
          const rows = yield* space.query(ReadSnapshot, undefined)
          expect(rows).toEqual(["projected"])
          yield* Scope.close(scope, Exit.void)
        }),
      ),
  )

  it.effect("does not run write materialization for a rejected mutation", () =>
    withJournal((journal) =>
      Effect.gen(function* () {
        let materialized = 0
        const layer = BrowserReplica.persistent(ownerLayer(journal), {
          name: "persistent-rejected",
          definition: TestDefinition,
          runtime: {
            service: NoteRuntime,
            make: runtimeFor(
              runtimeShape({
                afterWrite: Effect.sync(() => {
                  materialized += 1
                }),
              }),
            ).make,
          },
          handlers: Layer.merge(
            Changed.toLayer(() => Effect.fail(new ProbeError())),
            ReadSnapshot.toLayer(() => Effect.succeed([])),
          ),
          locals: Layer.empty,
        })
        const scope = yield* Scope.make()
        const context = yield* Layer.buildWithScope(
          layer.pipe(Layer.provide(projectionLayer)),
          scope,
        )
        const space = yield* spaceOf(context)
        const rejected = yield* space.mutate(Changed, "no").pipe(Effect.exit)
        expect(rejected._tag).toBe("Failure")
        expect(materialized).toBe(0)
        expect(yield* journal.entries).toEqual([])
        yield* Scope.close(scope, Exit.void)
      }),
    ),
  )

  it.effect("lets a vertical override the journal-first lifecycle", () =>
    withJournal((journal) =>
      Effect.gen(function* () {
        const trace: Array<string> = []
        let defaultCalls = 0
        const layer = persistentLayer(journal, {
          shape: runtimeShape({
            afterWrite: Effect.sync(() => {
              defaultCalls += 1
            }),
          }),
          lifecycle: Layer.succeed(Mutation.ClientLifecycle, {
            afterApply: (operation) =>
              Effect.sync(() => trace.push(`apply:${operation}`)),
            afterWrite: (operation) =>
              Effect.gen(function* () {
                const entries = yield* journal.entries.pipe(Effect.orDie)
                trace.push(`write:${operation}:${entries.length}`)
              }),
          }),
        })
        const scope = yield* Scope.make()
        const context = yield* Layer.buildWithScope(
          layer.pipe(Layer.provide(projectionLayer)),
          scope,
        )
        const space = yield* spaceOf(context)
        yield* space.mutate(Changed, "custom")
        expect(trace).toEqual([
          "apply:PersistentChanged.v1",
          "write:PersistentChanged.v1:1",
        ])
        expect(defaultCalls).toBe(0)
        yield* Scope.close(scope, Exit.void)
      }),
    ),
  )

  it.effect("provides the runtime service to extra locals", () =>
    withJournal((journal) =>
      Effect.gen(function* () {
        class Probe extends Context.Service<
          Probe,
          { readonly rows: Effect.Effect<ReadonlyArray<string>> }
        >()("PersistentConstructorTest/Probe") {}
        const layer = BrowserReplica.persistent(ownerLayer(journal), {
          name: "persistent-locals",
          definition: TestDefinition,
          runtime: {
            service: NoteRuntime,
            make: runtimeFor(runtimeShape({ rows: ["from-runtime"] })).make,
          },
          locals: Layer.effect(
            Probe,
            Effect.map(NoteRuntime, (runtime) => ({
              rows: runtime.all.pipe(Effect.orDie),
            })),
          ),
          handlers: Layer.merge(
            Changed.toLayer(({ payload }) => Effect.succeed(payload)),
            ReadSnapshot.toLayer(
              Effect.map(
                NoteRuntime,
                (runtime) => () => runtime.all.pipe(Effect.orDie),
              ),
            ),
          ),
        })
        const context = yield* Layer.build(
          layer.pipe(Layer.provide(projectionLayer)),
        )
        const probe = Context.get(context, Probe)
        expect(yield* probe.rows).toEqual(["from-runtime"])
      }),
    ),
  )

  it.effect("defaults changes to the projection runtime stream", () =>
    withJournal((journal) =>
      Effect.gen(function* () {
        const published = yield* PubSub.unbounded<void>()
        const layer = persistentLayer(journal, {
          shape: runtimeShape({
            changes: Stream.concat(
              Stream.make(undefined),
              Stream.fromPubSub(published),
            ),
          }),
        })
        const context = yield* Layer.build(
          layer.pipe(Layer.provide(projectionLayer)),
        )
        const space = yield* spaceOf(context)
        const seen = yield* Ref.make(0)
        yield* Effect.forkScoped(
          space.changes.pipe(
            Stream.take(2),
            Stream.runForEach(() => Ref.update(seen, (count) => count + 1)),
          ),
        )
        yield* Effect.yieldNow
        yield* PubSub.publish(published, undefined)
        yield* Effect.yieldNow
        expect(yield* Ref.get(seen)).toBe(2)
      }),
    ),
  )

  it.effect(
    "replays nothing by default and only selected tags on request",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          yield* seed(journal, "durable")
          const counts = { default: 0, selected: 0 }
          const build = (
            key: "default" | "selected",
            replay?: Replica.ReplaySelection,
          ) =>
            Effect.gen(function* () {
              // The default path omits `replay` entirely so the constructor's
              // own default decides; passing `replayNothing` explicitly would
              // not prove the default.
              const layer = persistentLayer(journal, {
                shape: runtimeShape({ rows: ["projected"] }),
                ...(replay === undefined ? {} : { replay }),
                onApply: () => {
                  counts[key] += 1
                },
              })
              const context = yield* Layer.build(
                layer.pipe(Layer.provide(projectionLayer)),
              )
              const space = yield* spaceOf(context)
              const rows = yield* space.query(ReadSnapshot, undefined)
              expect(rows).toEqual(["projected"])
            })
          yield* build("default")
          yield* build("selected", replayOnly([Changed.name]))
          expect(counts).toEqual({ default: 0, selected: 1 })
          expect(yield* journal.entries).toHaveLength(1)
        }),
      ),
  )

  it.effect(
    "keeps the runtime capability and typed error in the Layer channel",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const layer = BrowserReplica.persistent(ownerLayer(journal), {
          name: "persistent-types",
          definition: TestDefinition,
          runtime: {
            service: NoteRuntime,
            make: capabilityMake(runtimeShape()),
          },
          handlers: Layer.merge(
            Changed.toLayer(({ payload }) => Effect.succeed(payload)),
            ReadSnapshot.toLayer(() => Effect.succeed([])),
          ),
          locals: Layer.empty,
        })
        type Services = Layer.Services<typeof layer>
        expectTypeOf<
          Extract<Services, Capability>
        >().toEqualTypeOf<Capability>()
        expectTypeOf<Extract<Services, NoteRuntime>>().toEqualTypeOf<never>()
        expectTypeOf<
          Extract<Layer.Error<typeof layer>, RuntimeUnavailable>
        >().toEqualTypeOf<RuntimeUnavailable>()
        const missingHandler = BrowserReplica.persistent(ownerLayer(journal), {
          name: "persistent-missing-handler",
          definition: TestDefinition,
          runtime: {
            service: NoteRuntime,
            make: runtimeFor(runtimeShape()).make,
          },
          handlers: Changed.toLayer(({ payload }) => Effect.succeed(payload)),
          locals: Layer.empty,
        })
        // Omitting a declared query's handler keeps that handler identifier an
        // outstanding requirement instead of hiding it.
        type SnapshotHandler = Context.Service.Identifier<
          (typeof ReadSnapshot)["handler"]
        >
        expectTypeOf<
          Extract<Layer.Services<typeof missingHandler>, SnapshotHandler>
        >().toEqualTypeOf<SnapshotHandler>()
      }),
  )

  it.effect(
    "propagates a custom lifecycle's requirement and typed error through the constructor",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const lifecycle = Layer.effect(
          Mutation.ClientLifecycle,
          Effect.gen(function* () {
            const permitted = yield* LifecyclePermission
            if (!permitted) return yield* new LifecycleUnavailable()
            return {
              afterApply: () => Effect.void,
              afterWrite: () => Effect.void,
            }
          }),
        )
        const layer = BrowserReplica.persistent(ownerLayer(journal), {
          name: "persistent-lifecycle-types",
          definition: TestDefinition,
          runtime: {
            service: NoteRuntime,
            make: runtimeFor(runtimeShape()).make,
          },
          handlers: Layer.merge(
            Changed.toLayer(({ payload }) => Effect.succeed(payload)),
            ReadSnapshot.toLayer(() => Effect.succeed([])),
          ),
          locals: Layer.empty,
          lifecycle,
        })
        type Services = Layer.Services<typeof layer>
        expectTypeOf<
          Extract<Services, LifecyclePermission>
        >().toEqualTypeOf<LifecyclePermission>()
        expectTypeOf<
          Extract<Layer.Error<typeof layer>, LifecycleUnavailable>
        >().toEqualTypeOf<LifecycleUnavailable>()
        // Supplying the projection leaves only the lifecycle's own requirement
        // outstanding.
        const withProjection = layer.pipe(Layer.provide(projectionLayer))
        expectTypeOf<
          Extract<Layer.Services<typeof withProjection>, LifecyclePermission>
        >().toEqualTypeOf<LifecyclePermission>()
      }),
  )

  it.effect(
    "activates a definition-bound Note graph that observes its persisted write",
    () =>
      withJournal((journal) =>
        Effect.gen(function* () {
          const ownerScope = yield* Scope.make()
          const owner = yield* Scope.provide(
            makeAccountProjection({
              database: uniqueDatabase("atom"),
              schema: NoteProjectionSchema,
              indexedDb: fakeIndexedDb,
            }),
            ownerScope,
          )
          const layer = NoteReplica.layer(
            Layer.succeed(BrowserReplica.Owner, ownerOf(journal)),
          ).pipe(
            Layer.provide(
              Layer.succeed(
                ProjectionDatabase<typeof NoteProjectionVersion>(),
                owner,
              ),
            ),
          )
          const graphs = ReplicaAtom.family((_account: string) =>
            ReplicaAtom.make(layer),
          )
          const graph = graphs("alice")
          // The family retains the graph while its runtime is reachable.
          expect(graphs("alice")).toBe(graph)

          const bounds = ReplicaAtom.family((account: string) =>
            graph.bind(NoteStore.make(account), NoteDefinition),
          )
          const bound = bounds("alice")
          expect(bounds("alice")).toBe(bound)
          const query = bound.query(ReadNotes)(undefined)
          // Binding composes the same definition-scoped query family.
          expect(bound.query(ReadNotes)(undefined)).toBe(query)
          expect(
            graph.query(NoteStore.make("alice"), ReadNotes)(undefined),
          ).toBe(query)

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
          yield* Scope.close(ownerScope, Exit.void)
        }),
      ),
  )
})
