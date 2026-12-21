import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { Event, EventJournal, EventLogRemote } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import { expectTypeOf } from "vitest"
import * as BookmarkHandlers from "../src/bookmarks/BookmarkHandlers.ts"
import {
  BookmarkCompaction,
  BookmarkRow,
  BookmarksDefinition,
  ReadBookmarks,
  WriteBookmark,
  bookmarkStoreIdFor,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BookmarksReplica from "../src/bookmarks/BookmarksReplica.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Definition from "../src/replication/Definition.ts"
import { replayOnly } from "../src/replication/JournalReplay.ts"
import * as Mutation from "../src/replication/Mutation.ts"
import type { ProjectionReadError } from "../src/replication/projection/ProjectionReadError.ts"
import * as Query from "../src/replication/Query.ts"
import * as Replica from "../src/replication/Replica.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"

class OwnerConfig extends Context.Service<OwnerConfig, string>()(
  "BrowserReplicaTest/OwnerConfig",
) {}
class BuilderConfig extends Context.Service<BuilderConfig, string>()(
  "BrowserReplicaTest/BuilderConfig",
) {}
class CannotOpen extends Schema.TaggedError<
  CannotOpen,
  { readonly brand: unique symbol }
>()("CannotOpen", {}) {}
class CannotBuildHandler extends Schema.TaggedError<
  CannotBuildHandler,
  { readonly brand: unique symbol }
>()("CannotBuildHandler", {}) {}
class InvalidCalculation extends Schema.TaggedError<
  InvalidCalculation,
  { readonly brand: unique symbol }
>()("InvalidCalculation", {}) {}

const options = {
  name: "bookmarks",
  definition: BookmarksDefinition,
  resource: BookmarksDescriptor.resource,
  compaction: BookmarkCompaction,
  changes: Effect.succeed(Stream.make(undefined)),
}
const layer = <E, R>(owner: Layer.Layer<BrowserReplica.Owner, E, R>) =>
  BrowserReplica.layer(BrowserReplica.accountResource(owner, options), {
    ...options,
    handlers: Layer.merge(queryLayer, mutationLayer).pipe(
      Layer.provideMerge(BookmarkHandlers.projectionLayer),
    ),
  })

const ownerLayer = Layer.effect(
  BrowserReplica.Owner,
  Effect.flatMap(OwnerConfig, () => Effect.fail(new CannotOpen())),
)
const queryLayer = ReadBookmarks.toLayer(
  Effect.flatMap(BuilderConfig, (config) =>
    config === ""
      ? Effect.fail(new CannotBuildHandler())
      : Effect.succeed(() =>
          Effect.succeed<ReadonlyMap<string, Bookmark>>(new Map()),
        ),
  ),
)
const mutationLayer = WriteBookmark.toLayer(() => Effect.void)
const open = layer(ownerLayer)
const configured = open
const ownerConfig = Layer.succeed(OwnerConfig, "")
const builderConfig = Layer.succeed(BuilderConfig, "")
const config = Layer.merge(ownerConfig, builderConfig)

const checkGraphTypes = () => {
  // @ts-expect-error Opening requires all declared handlers, plus the owner's dependencies.
  ReplicaAtom.make(open)

  const graph = ReplicaAtom.make(configured.pipe(Layer.provide(config)))
  const space = bookmarkStoreIdFor("alice")
  const rows = graph.query(space, ReadBookmarks)(undefined)
  const write = graph.mutation(space, WriteBookmark)
  // @ts-expect-error Query atoms are read-only.
  void rows.write
  // @ts-expect-error ReadBookmarks has a void payload.
  graph.query(space, ReadBookmarks)({})
  // @ts-expect-error Mutation input is the EventRow payload, not the row itself.
  AtomRegistry.make().set(write, { characterId: "fox", createdAt: new Date(0) })
  type BuildError = Layer.Error<typeof configured>
  expectTypeOf<typeof rows>().toEqualTypeOf<
    Atom.Atom<
      AsyncResult.AsyncResult<
        ReadonlyMap<string, Bookmark>,
        | BuildError
        | BrowserReplica.UnknownSpace
        | BrowserReplica.UnknownOperation
        | ProjectionReadError
        | Cause.NoSuchElementError
      >
    >
  >()
  expectTypeOf<Parameters<typeof write.write>[1]>().toEqualTypeOf<
    typeof BookmarkRow.payload.Type | typeof Atom.Reset | typeof Atom.Interrupt
  >()
  // The native write returns `EventJournal.EventJournalError`; the command atom
  // must expose it instead of narrowing it away.
  expectTypeOf<
    ReplicaAtom.CommandError<typeof WriteBookmark, BuildError>
  >().toEqualTypeOf<
    | BuildError
    | BrowserReplica.UnknownSpace
    | BrowserReplica.UnknownOperation
    | Mutation.Rejection<typeof WriteBookmark>
    | EventJournal.EventJournalError
  >()
  expectTypeOf<typeof write>().toEqualTypeOf<
    Atom.Writable<
      AsyncResult.AsyncResult<
        Mutation.Success<typeof WriteBookmark>,
        ReplicaAtom.CommandError<typeof WriteBookmark, BuildError>
      >,
      Mutation.Payload<typeof WriteBookmark> | Atom.Reset | Atom.Interrupt
    >
  >()
}
void checkGraphTypes

const account = "alice"
const space = bookmarkStoreIdFor(account)
const localOwner = Effect.map(EventJournal.makeMemory, (journal) => {
  const platform: ReplicaPlatform = {
    resolveAddress: replicaAddressForDatabase,
    journal: () => Layer.succeed(EventJournal.EventJournal, journal),
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    registerIdentity: () => Effect.void,
    withIdentityLock: (_id, effect) => effect,
    persistent: KeyValueStore.layerMemory,
    session: KeyValueStore.layerMemory,
    recoveryHints: Stream.empty,
  }
  return {
    owner: BrowserReplica.Owner.of({ userId: account, platform }),
    journal,
  }
})

const gatedOwner = <E>(
  ready: Effect.Effect<BrowserReplica.Owner["Service"], E>,
) =>
  Effect.gen(function* () {
    const started = yield* Deferred.make<void>()
    const release = yield* Deferred.make<void>()
    const closed = yield* Deferred.make<void>()
    const layer = Layer.effect(
      BrowserReplica.Owner,
      Effect.gen(function* () {
        yield* Effect.addFinalizer(() => Deferred.succeed(closed, undefined))
        yield* Deferred.succeed(started, undefined)
        yield* Deferred.await(release)
        return yield* ready
      }),
    )
    return { layer, started, release, closed }
  })

const makeRegistry = Effect.acquireRelease(
  Effect.sync(() => AtomRegistry.make()),
  (registry) => Effect.sync(() => registry.dispose()),
)
const settled = { suspendOnWaiting: true }
const firstBookmark = BookmarkRow.set({
  characterId: "fox",
  createdAt: new Date(0),
}).payload
const secondBookmark = BookmarkRow.set({
  characterId: "wolf",
  createdAt: new Date(0),
}).payload

const CalculateEvent = Event.make({
  tag: "Calculate.v1",
  primaryKey: () => "answer",
  payload: Schema.Finite,
  success: Schema.Finite,
  error: InvalidCalculation,
})
const Calculate = Mutation.make(CalculateEvent.tag, {
  version: 1,
  event: CalculateEvent,
})
const CalculateDefinition = Definition.make({
  version: 1,
  models: [],
  mutations: [Calculate],
})

describe("browser replica composition", () => {
  it("preserves owner and handler builder channels", () => {
    expectTypeOf<Layer.Services<typeof open>>().toEqualTypeOf<
      OwnerConfig | BuilderConfig
    >()
    expectTypeOf<Layer.Services<typeof configured>>().toEqualTypeOf<
      OwnerConfig | BuilderConfig
    >()
    expectTypeOf<
      Extract<Layer.Error<typeof configured>, CannotOpen | CannotBuildHandler>
    >().toEqualTypeOf<CannotOpen | CannotBuildHandler>()
  })

  it.effect("returns the handler build failure before opening storage", () =>
    Effect.gen(function* () {
      const { owner } = yield* localOwner
      const ownerLayer = Layer.succeed(BrowserReplica.Owner, owner)
      const error = yield* Layer.build(
        layer(ownerLayer).pipe(Layer.provide(builderConfig)),
      ).pipe(Effect.flip)
      expect(error).toBeInstanceOf(CannotBuildHandler)
    }),
  )

  it.effect("returns the owner failure through the provided layer", () =>
    Effect.gen(function* () {
      const owner = ownerLayer.pipe(Layer.provide(ownerConfig))
      const error = yield* Layer.build(
        layer(owner).pipe(Layer.provide(builderConfig)),
      ).pipe(Effect.flip)
      expect(error).toBeInstanceOf(CannotOpen)
    }),
  )

  it.effect("rejects a conflicting query provider during layer build", () =>
    Effect.gen(function* () {
      const owner = Layer.succeed(BrowserReplica.Owner, {
        userId: "alice",
        get platform(): never {
          throw new Error("Checked the platform before the query contract")
        },
      })
      const conflictingQuery = Query.make(ReadBookmarks.name, {
        success: Schema.Boolean,
      }).toLayer(() => Effect.succeed(true))
      const competing = Layer.merge(queryLayer, conflictingQuery)
      const result = yield* Layer.build(
        BrowserReplica.layer(BrowserReplica.accountResource(owner, options), {
          ...options,
          handlers: Layer.merge(mutationLayer, competing).pipe(
            Layer.provideMerge(BookmarkHandlers.projectionLayer),
          ),
        }).pipe(Layer.provide(Layer.succeed(BuilderConfig, "configured"))),
      ).pipe(Effect.exit)
      expect(result._tag).toBe("Failure")
      if (result._tag === "Failure")
        expect(Cause.pretty(result.cause)).toContain(
          "Incompatible handler contract for Replication/Query/ReadBookmarks",
        )
    }),
  )

  it.effect(
    "rejects an undeclared replay tag before touching storage or platform",
    () =>
      Effect.gen(function* () {
        let touches = 0
        const platform = new Proxy({} as ReplicaPlatform, {
          get() {
            touches++
            throw new Error("platform touched")
          },
        })
        const error = yield* Replica.openLog(
          {
            resource: BookmarksDescriptor.resource,
            resourceKey: account,
            identityStorageKey: "replay-selection-identity",
            compaction: BookmarkCompaction,
            syncPolicy: { _tag: "AlwaysOnline" },
          },
          Definition.eventLogSchema(BookmarksDefinition),
          () => Layer.empty,
          account,
          platform,
          { _tag: "Default" },
          replayOnly(["NotDeclared.v1"]),
        ).pipe(Effect.scoped, Effect.flip)
        expect(error).toBeInstanceOf(Replica.ReplicaReplaySelectionError)
        expect(error).toMatchObject({ tag: "NotDeclared.v1" })
        expect(touches).toBe(0)
      }),
  )

  it.effect(
    "reports native mutation success values and rejects without appending",
    () =>
      Effect.gen(function* () {
        const { owner, journal } = yield* localOwner
        const graph = ReplicaAtom.make(
          BrowserReplica.layer(
            BrowserReplica.accountResource(
              Layer.succeed(BrowserReplica.Owner, owner),
              {
                ...options,
                compaction: Layer.empty,
              },
            ),
            {
              ...options,
              definition: CalculateDefinition,
              handlers: Calculate.toLayer(({ payload }) =>
                payload < 0
                  ? Effect.fail(new InvalidCalculation())
                  : Effect.succeed(payload * 2),
              ),
            },
          ),
        )
        const registry = yield* makeRegistry
        const calculate = graph.mutation(space, Calculate)
        registry.set(calculate, 21)
        const value = yield* AtomRegistry.getResult(
          registry,
          calculate,
          settled,
        )
        expect(value).toBe(42)
        registry.set(calculate, -1)
        const error = yield* AtomRegistry.getResult(
          registry,
          calculate,
          settled,
        ).pipe(Effect.flip)
        expect(error).toBeInstanceOf(InvalidCalculation)
        const entries = yield* journal.entries
        expect(entries).toMatchObject([
          { event: Calculate.name, primaryKey: "answer" },
        ])
      }),
  )

  it.effect("cancels a gated native write when its registry is disposed", () =>
    Effect.gen(function* () {
      const { owner, journal: nativeJournal } = yield* localOwner
      const entered = yield* Deferred.make<void>()
      const releaseWrite = yield* Deferred.make<void>()
      const journal = EventJournal.EventJournal.of({
        ...nativeJournal,
        writeMany: (options) =>
          Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(releaseWrite)),
            Effect.andThen(nativeJournal.writeMany(options)),
          ),
      })
      const ownerWithJournal = {
        ...owner,
        platform: {
          ...owner.platform,
          journal: () => Layer.succeed(EventJournal.EventJournal, journal),
        },
      }
      const graph = ReplicaAtom.make(
        BookmarksReplica.layerMemory(
          Layer.succeed(BrowserReplica.Owner, ownerWithJournal),
        ),
      )
      const registry = yield* makeRegistry
      registry.set(graph.mutation(space, WriteBookmark), firstBookmark)
      yield* Deferred.await(entered)
      registry.dispose()
      yield* Deferred.succeed(releaseWrite, undefined)
      const entries = yield* nativeJournal.entries
      expect(entries).toEqual([])
    }),
  )

  it.effect("clears command pending state when interrupted", () =>
    Effect.gen(function* () {
      const { owner, journal: nativeJournal } = yield* localOwner
      const entered = yield* Deferred.make<void>()
      const journal = EventJournal.EventJournal.of({
        ...nativeJournal,
        writeMany: () =>
          Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Effect.never),
          ),
      })
      const graph = ReplicaAtom.make(
        BookmarksReplica.layerMemory(
          Layer.succeed(BrowserReplica.Owner, {
            ...owner,
            platform: {
              ...owner.platform,
              journal: () => Layer.succeed(EventJournal.EventJournal, journal),
            },
          }),
        ),
      )
      const registry = yield* makeRegistry
      const save = graph.mutation(space, WriteBookmark)
      registry.mount(save)
      registry.set(save, firstBookmark)
      yield* Deferred.await(entered)
      expect(AsyncResult.isWaiting(registry.get(save))).toBe(true)
      registry.set(save, Atom.Interrupt)
      yield* Effect.yieldNow
      expect(AsyncResult.isWaiting(registry.get(save))).toBe(false)
      expect(yield* nativeJournal.entries).toEqual([])
    }),
  )

  it.effect(
    "keeps an accepted native write alive after its atom is unmounted",
    () =>
      Effect.gen(function* () {
        const { owner, journal: nativeJournal } = yield* localOwner
        const entered = yield* Deferred.make<void>()
        const releaseWrite = yield* Deferred.make<void>()
        const completed = yield* Deferred.make<void>()
        let gateWrite = true
        const journal = EventJournal.EventJournal.of({
          ...nativeJournal,
          writeMany: (options) =>
            Effect.suspend(() => {
              if (!gateWrite) return nativeJournal.writeMany(options)
              gateWrite = false
              return Deferred.succeed(entered, undefined).pipe(
                Effect.andThen(Deferred.await(releaseWrite)),
                Effect.andThen(nativeJournal.writeMany(options)),
              )
            }),
        })
        const ownerWithJournal = {
          ...owner,
          platform: {
            ...owner.platform,
            journal: () => Layer.succeed(EventJournal.EventJournal, journal),
          },
        }
        let ownerClosed = false
        const viewOwner = Atom.make(
          Effect.acquireRelease(Effect.succeed("owner"), () =>
            Effect.sync(() => {
              ownerClosed = true
            }),
          ),
        )
        const graph = ReplicaAtom.make(
          BookmarksReplica.layerMemory(
            Layer.succeed(BrowserReplica.Owner, ownerWithJournal),
          ),
          { owner: () => viewOwner },
        )
        const registry = AtomRegistry.make({ defaultIdleTTL: 0 })
        const save = graph.mutation(space, WriteBookmark, () =>
          Effect.sync(() => {
            commits += 1
            return Deferred.succeed(completed, undefined)
          }).pipe(Effect.flatten),
        )
        let commits = 0
        const unmount = registry.mount(save)
        registry.set(save, firstBookmark)
        yield* Deferred.await(entered)
        unmount()
        expect(ownerClosed).toBe(false)
        yield* Deferred.succeed(releaseWrite, undefined)
        yield* Deferred.await(completed)
        expect(commits).toBe(1)
        const entries = yield* nativeJournal.entries
        expect(entries).toHaveLength(1)
        registry.dispose()
        expect(ownerClosed).toBe(true)
      }),
  )

  it.effect(
    "keeps the newest typed failure after an older command succeeds",
    () =>
      Effect.gen(function* () {
        const { owner } = yield* localOwner
        const started = yield* Deferred.make<void>()
        const release = yield* Deferred.make<void>()
        const graph = ReplicaAtom.make(
          BrowserReplica.layer(
            BrowserReplica.accountResource(
              Layer.succeed(BrowserReplica.Owner, owner),
              { ...options, compaction: Layer.empty },
            ),
            {
              ...options,
              definition: CalculateDefinition,
              handlers: Calculate.toLayer(({ payload }) =>
                payload < 0
                  ? Effect.fail(new InvalidCalculation())
                  : Effect.succeed(payload * 10),
              ),
            },
          ),
        )
        const registry = yield* makeRegistry
        const calculate = graph.mutation(space, Calculate, (success) =>
          success === 10
            ? Deferred.succeed(started, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
              )
            : Effect.void,
        )
        registry.set(calculate, 1)
        yield* Deferred.await(started)
        registry.set(calculate, -1)
        const error = yield* AtomRegistry.getResult(
          registry,
          calculate,
          settled,
        ).pipe(Effect.flip)
        expect(error).toBeInstanceOf(InvalidCalculation)
        yield* Deferred.succeed(release, undefined)
        const latestError = yield* AtomRegistry.getResult(
          registry,
          calculate,
          settled,
        ).pipe(Effect.flip)
        expect(latestError).toBeInstanceOf(InvalidCalculation)
      }),
  )

  it.effect(
    "keeps the newest command pending when the older command finishes first",
    () =>
      Effect.gen(function* () {
        const { owner, journal } = yield* localOwner
        const startedOne = yield* Deferred.make<void>()
        const startedTwo = yield* Deferred.make<void>()
        const releaseOne = yield* Deferred.make<void>()
        const releaseTwo = yield* Deferred.make<void>()
        const graph = ReplicaAtom.make(
          BrowserReplica.layer(
            BrowserReplica.accountResource(
              Layer.succeed(BrowserReplica.Owner, owner),
              { ...options, compaction: Layer.empty },
            ),
            {
              ...options,
              definition: CalculateDefinition,
              handlers: Calculate.toLayer(({ payload }) =>
                Effect.succeed(payload * 10),
              ),
            },
          ),
        )
        const registry = yield* makeRegistry
        const calculate = graph.mutation(space, Calculate, (success) =>
          success === 10
            ? Deferred.succeed(startedOne, undefined).pipe(
                Effect.andThen(Deferred.await(releaseOne)),
              )
            : Deferred.succeed(startedTwo, undefined).pipe(
                Effect.andThen(Deferred.await(releaseTwo)),
              ),
        )
        registry.set(calculate, 1)
        yield* Deferred.await(startedOne)
        registry.set(calculate, 2)
        yield* Deferred.await(startedTwo)
        yield* Deferred.succeed(releaseOne, undefined)
        expect(AsyncResult.isWaiting(registry.get(calculate))).toBe(true)
        yield* Deferred.succeed(releaseTwo, undefined)
        const value = yield* AtomRegistry.getResult(
          registry,
          calculate,
          settled,
        )
        expect(value).toBe(20)
        const entries = yield* journal.entries
        expect(entries).toHaveLength(2)
      }),
  )

  it.effect(
    "settles to the newest command when concurrent writes finish out of order",
    () =>
      Effect.gen(function* () {
        const { owner, journal } = yield* localOwner
        const startedOne = yield* Deferred.make<void>()
        const startedTwo = yield* Deferred.make<void>()
        const releaseOne = yield* Deferred.make<void>()
        const releaseTwo = yield* Deferred.make<void>()
        const graph = ReplicaAtom.make(
          BrowserReplica.layer(
            BrowserReplica.accountResource(
              Layer.succeed(BrowserReplica.Owner, owner),
              { ...options, compaction: Layer.empty },
            ),
            {
              ...options,
              definition: CalculateDefinition,
              handlers: Calculate.toLayer(({ payload }) =>
                Effect.succeed(payload * 10),
              ),
            },
          ),
        )
        const registry = yield* makeRegistry
        const calculate = graph.mutation(space, Calculate, (success) =>
          success === 10
            ? Deferred.succeed(startedOne, undefined).pipe(
                Effect.andThen(Deferred.await(releaseOne)),
              )
            : Deferred.succeed(startedTwo, undefined).pipe(
                Effect.andThen(Deferred.await(releaseTwo)),
              ),
        )
        registry.set(calculate, 1)
        yield* Deferred.await(startedOne)
        registry.set(calculate, 2)
        yield* Deferred.await(startedTwo)
        yield* Deferred.succeed(releaseTwo, undefined)
        yield* Deferred.succeed(releaseOne, undefined)
        const value = yield* AtomRegistry.getResult(
          registry,
          calculate,
          settled,
        )
        expect(value).toBe(20)
        const entries = yield* journal.entries
        expect(entries).toHaveLength(2)
      }),
  )

  it.effect("persists every command written in one registry batch", () =>
    Effect.gen(function* () {
      const { owner, journal } = yield* localOwner
      const graph = ReplicaAtom.make(
        BookmarksReplica.layerMemory(
          Layer.succeed(BrowserReplica.Owner, owner),
        ),
      )
      const registry = yield* makeRegistry
      const save = graph.mutation(space, WriteBookmark)
      Atom.batch(() => {
        registry.set(save, firstBookmark)
        registry.set(save, secondBookmark)
      })
      yield* AtomRegistry.getResult(registry, save, settled)
      const entries = yield* journal.entries
      expect(entries.map((entry) => entry.primaryKey).sort()).toEqual([
        "fox",
        "wolf",
      ])
    }),
  )

  it.effect(
    "persists both commands submitted while the shared owner is building",
    () =>
      Effect.gen(function* () {
        const { owner, journal } = yield* localOwner
        const gate = yield* gatedOwner(Effect.succeed(owner))
        const graph = ReplicaAtom.make(BookmarksReplica.layerMemory(gate.layer))
        const registry = yield* makeRegistry
        const save = graph.mutation(space, WriteBookmark)
        registry.set(save, firstBookmark)
        yield* Deferred.await(gate.started)
        registry.set(save, secondBookmark)
        yield* Deferred.succeed(gate.release, undefined)
        yield* AtomRegistry.getResult(registry, save, settled)
        const entries = yield* journal.entries
        expect(entries.map((entry) => entry.primaryKey).sort()).toEqual([
          "fox",
          "wolf",
        ])
      }),
  )

  it.effect("surfaces the typed build failure to queued commands", () =>
    Effect.gen(function* () {
      const gate = yield* gatedOwner(Effect.fail(new CannotOpen()))
      const graph = ReplicaAtom.make(BookmarksReplica.layerMemory(gate.layer))
      const registry = yield* makeRegistry
      const save = graph.mutation(space, WriteBookmark)
      registry.set(save, firstBookmark)
      yield* Deferred.await(gate.started)
      registry.set(save, secondBookmark)
      yield* Deferred.succeed(gate.release, undefined)
      const error = yield* AtomRegistry.getResult(registry, save, settled).pipe(
        Effect.flip,
      )
      expect(error).toBeInstanceOf(CannotOpen)
      yield* Deferred.await(gate.closed)
    }),
  )

  it.effect(
    "disposal interrupts queued commands and finalizes the building owner",
    () =>
      Effect.gen(function* () {
        const { owner, journal } = yield* localOwner
        const gate = yield* gatedOwner(Effect.succeed(owner))
        const graph = ReplicaAtom.make(BookmarksReplica.layerMemory(gate.layer))
        const registry = yield* makeRegistry
        const save = graph.mutation(space, WriteBookmark)
        registry.set(save, firstBookmark)
        yield* Deferred.await(gate.started)
        registry.set(save, secondBookmark)
        registry.dispose()
        yield* Deferred.await(gate.closed)
        yield* Deferred.succeed(gate.release, undefined)
        const entries = yield* journal.entries
        expect(entries).toEqual([])
      }),
  )
})
