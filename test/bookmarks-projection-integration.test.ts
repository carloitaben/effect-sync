import { IndexedDb } from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import { RpcClient, RpcSerialization } from "effect/rpc"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { indexedDB, IDBKeyRange } from "fake-indexeddb"
import {
  AppProjectionSchema as AccountProjectionSchema,
  AppProjectionVersion as AccountProjectionVersion,
  accountProjectionDatabase,
} from "../src/app/AppDatabase.ts"
import {
  AccountRuntime,
  accountKey,
  makeReplicaAtoms,
} from "../src/app/AppRuntime.ts"
import { BookmarkProjection } from "../src/bookmarks/BookmarkProjection.ts"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  bookmarkStoreIdFor,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BookmarksReplica from "../src/bookmarks/BookmarksReplica.ts"
import {
  makeAccountProjection,
  makeProjectionDatabase,
  ProjectionDatabase,
  type AccountProjection,
} from "../src/replication/browser/AccountProjection.ts"
import { makeJournalHintPoster } from "../src/replication/browser/JournalHints.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import { ProjectionReadError } from "../src/replication/projection/ProjectionErrors.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import {
  resolveReplicaAddress,
  type AccountReplicaPlatform,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"
import {
  deleteMeta,
  inspectMeta,
  inspectProgress,
  inspectRows,
} from "./bookmark-materializer-harness.ts"
import { check, eventually } from "./harness.ts"

type Account = { readonly serverUrl: string; readonly userId: string }
let counter = 0
const uniqueServer = () =>
  `http://bookmarks-projection-${Date.now()}-${counter++}`

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

interface Factory {
  readonly factory: IDBFactory
  readonly opens: Array<string>
  readonly connections: Map<string, IDBDatabase>
  close(name: string): void
}

const trackingFactory = (): Factory => {
  const opens: Array<string> = []
  const connections = new Map<string, IDBDatabase>()
  const factory = {
    open(name: string, version?: number) {
      opens.push(name)
      const request =
        version === undefined
          ? indexedDB.open(name)
          : indexedDB.open(name, version)
      request.addEventListener(
        "success",
        () => {
          if (!connections.has(name)) connections.set(name, request.result)
        },
        { once: true },
      )
      return request
    },
    deleteDatabase: (name: string) => indexedDB.deleteDatabase(name),
    cmp: (first: IDBValidKey, second: IDBValidKey) =>
      indexedDB.cmp(first, second),
    databases: () =>
      indexedDB.databases === undefined
        ? Promise.resolve([])
        : indexedDB.databases(),
  }
  return {
    factory,
    opens,
    connections,
    close(name) {
      connections.get(name)?.close()
    },
  }
}

const trackedLayer = (factory: IDBFactory) =>
  Layer.succeed(
    IndexedDb.IndexedDb,
    IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
  )

const makePlatform = () => {
  const journals = new Map<string, EventJournal.EventJournal["Service"]>()
  const journalFor = (database: string) => {
    const existing = journals.get(database)
    if (existing !== undefined) return existing
    const journal = Effect.runSync(EventJournal.makeMemory)
    journals.set(database, journal)
    return journal
  }
  const platformFor = (account: Account): ReplicaPlatform => ({
    resolveAddress: (database) => resolveReplicaAddress(database, account),
    // Mirror the browser journal: post a coarse hint after a durable commit so
    // sibling replica layers/tabs recheck. The receiver is a distinct
    // BroadcastChannel object, so same-process delivery works too.
    journal: (database) =>
      Layer.effect(
        EventJournal.EventJournal,
        Effect.gen(function* () {
          const post = yield* makeJournalHintPoster(database)
          const journal = journalFor(database)
          return EventJournal.EventJournal.of({
            ...journal,
            writeMany: (options) =>
              journal.writeMany(options).pipe(Effect.tap(() => post)),
            writeFromRemote: (options) =>
              journal.writeFromRemote(options).pipe(Effect.tap(() => post)),
          })
        }),
      ),
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    registerIdentity: () => Effect.void,
    withIdentityLock: (_account, effect) => effect,
    persistent: KeyValueStore.layerMemory,
    session: KeyValueStore.layerMemory,
    recoveryHints: Stream.empty,
  })
  return { journals, journalFor, platformFor }
}

const protocolLayer = Layer.effect(
  RpcClient.Protocol,
  RpcClient.Protocol.make(() =>
    Effect.gen(function* () {
      const serialization = yield* RpcSerialization.RpcSerialization
      return {
        send: () => Effect.void,
        supportsAck: false,
        supportsTransferables: false,
        codecFor: serialization.codecFor,
      }
    }),
  ),
).pipe(Layer.provide(RpcSerialization.layerSchemaBinary()))

const accountPlatformFor =
  (platform: ReturnType<typeof makePlatform>) =>
  (account: Account): AccountReplicaPlatform => ({
    ...platform.platformFor(account),
    directoryJournal: (database) =>
      Layer.succeed(EventJournal.EventJournal, platform.journalFor(database)),
    protocol: () => protocolLayer,
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
  })

const openOwner = (
  account: Account,
  indexedDb: Layer.Layer<IndexedDb.IndexedDb>,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const projection = yield* Scope.provide(
      makeAccountProjection({
        database: accountProjectionDatabase(account),
        schema: AccountProjectionSchema,
        indexedDb,
      }),
      scope,
    )
    return { projection, scope }
  })

const bookmark = (characterId: string, msecs = 0): Bookmark => ({
  characterId,
  createdAt: new Date(msecs),
})

const encodeBookmark = Schema.encodeSync(
  SchemaBinary.toCodec(BookmarkRow.payload),
)

const projectionLayer = (
  projection: AccountProjection<typeof AccountProjectionVersion>,
) => Layer.succeed(ProjectionDatabase, makeProjectionDatabase(projection))

const openAtomGraph = (
  owner: BrowserReplica.Owner["Service"],
  projection: AccountProjection<typeof AccountProjectionVersion>,
) => {
  const graph = ReplicaAtom.make(
    BookmarksReplica.layer.pipe(
      Layer.provide(Layer.succeed(BrowserReplica.Owner, owner)),
      Layer.provide(projectionLayer(projection)),
    ),
  )
  const space = BookmarksDescriptor.resource.make(owner.userId)
  const rows = graph.query(space, ReadBookmarks)(undefined)
  const write = graph.mutation(space, WriteBookmark)
  const rebuild = graph.runtime.fn<void>()(() =>
    BookmarkProjection.rebuild.pipe(Effect.asVoid),
  )
  return { graph, rows, write, rebuild }
}

const settled = { suspendOnWaiting: true } as const

describe("persistent bookmark vertical", () => {
  it.live(
    "explicit memory adapter still serves the map without IndexedDB",
    () =>
      Effect.gen(function* () {
        const platform = makePlatform()
        const owner = BrowserReplica.Owner.of({
          userId: "memory",
          platform: platform.platformFor({
            serverUrl: uniqueServer(),
            userId: "memory",
          }),
        })
        // No projection is supplied: the memory adapter must not need IndexedDB.
        const graph = ReplicaAtom.make(
          BookmarksReplica.layerMemory(
            Layer.succeed(BrowserReplica.Owner, owner),
          ),
        )
        const space = BookmarksDescriptor.resource.make("memory")
        const rows = graph.query(space, ReadBookmarks)(undefined)
        const write = graph.mutation(space, WriteBookmark)
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()))
        registry.mount(rows)
        const value = (expected: ReadonlyMap<string, Bookmark>) =>
          eventually(
            check(() =>
              expect(registry.get(rows)).toMatchObject({
                _tag: "Success",
                value: expected,
              }),
            ),
          )
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(registry.get(rows))).toBe(true),
          ),
        )
        registry.set(write, BookmarkRow.set(bookmark("fox")).payload)
        yield* AtomRegistry.getResult(registry, write, settled)
        yield* value(new Map([["fox", bookmark("fox")]]))
      }),
  )

  it.live(
    "ReplicaAtom query reconciles, writes journal-first, and materializes rows",
    () =>
      Effect.gen(function* () {
        const account = { serverUrl: uniqueServer(), userId: "alice" }
        const platform = makePlatform()
        const { projection, scope } = yield* openOwner(account, fakeIndexedDb)
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const owner = BrowserReplica.Owner.of({
          userId: account.userId,
          platform: platform.platformFor(account),
        })
        const { rows, write } = openAtomGraph(owner, projection)
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()))
        registry.mount(rows)
        yield* eventually(
          check(() =>
            expect(registry.get(rows)).toMatchObject({
              _tag: "Success",
              value: new Map(),
            }),
          ),
        )

        const namespace = bookmarkStoreIdFor(account.userId)
        const database = accountProjectionDatabase(account)
        const initialMeta = yield* inspectMeta(database, namespace)
        expect(initialMeta).toMatchObject({
          namespace,
          schemaVersion: 1,
        })
        const initialRevision = initialMeta?.revision ?? 0
        expect(initialRevision).toBeGreaterThan(0)

        registry.set(write, BookmarkRow.set(bookmark("fox", 1)).payload)
        yield* AtomRegistry.getResult(registry, write, settled)

        // The mutation completes only after post-commit materialization.
        const journal = platform.journalFor(
          resolveReplicaAddress(
            BookmarksDescriptor.resource.journalDatabase(account.userId),
            account,
          ).database,
        )
        const entries = yield* journal.entries
        expect(entries.map((entry) => entry.primaryKey)).toEqual(["fox"])
        const materializedRows = yield* inspectRows(database, namespace)
        const progress = yield* inspectProgress(database, namespace)
        const meta = yield* inspectMeta(database, namespace)
        expect(materializedRows).toMatchObject([
          {
            namespace,
            characterId: "fox",
            createdAt: bookmark("fox", 1).createdAt,
          },
        ])
        expect(progress).toHaveLength(1)
        expect(meta).toMatchObject({
          namespace,
          schemaVersion: 1,
          revision: initialRevision + 1,
        })
        yield* eventually(
          check(() =>
            expect(registry.get(rows)).toMatchObject({
              _tag: "Success",
              value: new Map([["fox", bookmark("fox", 1)]]),
            }),
          ),
        )
      }),
  )

  it.live(
    "reload with a cold projection reconciles the durable journal before reads",
    () =>
      Effect.gen(function* () {
        const account = { serverUrl: uniqueServer(), userId: "cold" }
        const platform = makePlatform()
        const namespace = bookmarkStoreIdFor(account.userId)
        const database = accountProjectionDatabase(account)
        const journalDatabase = resolveReplicaAddress(
          BookmarksDescriptor.resource.journalDatabase(account.userId),
          account,
        ).database

        const first = yield* openOwner(account, fakeIndexedDb)
        const firstOwner = BrowserReplica.Owner.of({
          userId: account.userId,
          platform: platform.platformFor(account),
        })
        const firstGraph = openAtomGraph(firstOwner, first.projection)
        const registry = AtomRegistry.make()
        registry.mount(firstGraph.rows)
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(registry.get(firstGraph.rows))).toBe(
              true,
            ),
          ),
        )
        registry.set(
          firstGraph.write,
          BookmarkRow.set(bookmark("fox", 2)).payload,
        )
        yield* AtomRegistry.getResult(registry, firstGraph.write, settled)
        registry.dispose()
        yield* Scope.close(first.scope, Exit.void)

        // The journal holds the entry but a fresh tab has no derived rows.
        yield* Effect.callback<void>((resume) => {
          const request = indexedDB.deleteDatabase(database)
          request.onsuccess = () => resume(Effect.void)
          request.onerror = () =>
            resume(Effect.die(request.error ?? new Error("delete failed")))
          request.onblocked = () =>
            resume(Effect.die(new Error("delete blocked")))
        })

        const second = yield* openOwner(account, fakeIndexedDb)
        yield* Effect.addFinalizer(() => Scope.close(second.scope, Exit.void))
        const secondOwner = BrowserReplica.Owner.of({
          userId: account.userId,
          platform: platform.platformFor(account),
        })
        const secondGraph = openAtomGraph(secondOwner, second.projection)
        const reopened = AtomRegistry.make()
        yield* Effect.addFinalizer(() => Effect.sync(() => reopened.dispose()))
        reopened.mount(secondGraph.rows)
        yield* eventually(
          check(() =>
            expect(reopened.get(secondGraph.rows)).toMatchObject({
              _tag: "Success",
              value: new Map([["fox", bookmark("fox", 2)]]),
            }),
          ),
        )
        const coldEntries = yield* platform.journalFor(journalDatabase).entries
        expect(coldEntries.map((entry) => entry.primaryKey)).toEqual(["fox"])
        const coldRows = yield* inspectRows(database, namespace)
        expect(coldRows).toHaveLength(1)
      }),
  )

  it.live(
    "one account projection is shared across replica layers and isolated per account",
    () =>
      Effect.gen(function* () {
        const tracked = trackingFactory()
        const indexedDb = trackedLayer(tracked.factory)
        const account = { serverUrl: uniqueServer(), userId: "shared" }
        const platform = makePlatform()
        const opened = yield* openOwner(account, indexedDb)
        yield* Effect.addFinalizer(() => Scope.close(opened.scope, Exit.void))
        const owner = BrowserReplica.Owner.of({
          userId: account.userId,
          platform: platform.platformFor(account),
        })

        const first = openAtomGraph(owner, opened.projection)
        const second = openAtomGraph(owner, opened.projection)
        const firstRegistry = AtomRegistry.make()
        const secondRegistry = AtomRegistry.make()
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            firstRegistry.dispose()
            secondRegistry.dispose()
          }),
        )
        firstRegistry.mount(first.rows)
        secondRegistry.mount(second.rows)
        yield* eventually(
          check(() => {
            expect(AsyncResult.isSuccess(firstRegistry.get(first.rows))).toBe(
              true,
            )
            expect(AsyncResult.isSuccess(secondRegistry.get(second.rows))).toBe(
              true,
            )
          }),
        )
        firstRegistry.set(
          first.write,
          BookmarkRow.set(bookmark("fox", 3)).payload,
        )
        yield* AtomRegistry.getResult(firstRegistry, first.write, settled)
        yield* eventually(
          check(() =>
            expect(secondRegistry.get(second.rows)).toMatchObject({
              _tag: "Success",
              value: new Map([["fox", bookmark("fox", 3)]]),
            }),
          ),
        )
        const projectionDatabase = accountProjectionDatabase(account)
        expect(
          tracked.opens.filter((name) => name === projectionDatabase),
        ).toHaveLength(1)

        const other = { serverUrl: account.serverUrl, userId: "other" }
        const otherOwner = yield* openOwner(other, indexedDb)
        yield* Effect.addFinalizer(() =>
          Scope.close(otherOwner.scope, Exit.void),
        )
        const otherGraph = openAtomGraph(
          BrowserReplica.Owner.of({
            userId: other.userId,
            platform: platform.platformFor(other),
          }),
          otherOwner.projection,
        )
        const otherRegistry = AtomRegistry.make()
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => otherRegistry.dispose()),
        )
        otherRegistry.mount(otherGraph.rows)
        yield* eventually(
          check(() =>
            expect(otherRegistry.get(otherGraph.rows)).toMatchObject({
              _tag: "Success",
              value: new Map(),
            }),
          ),
        )
        expect(tracked.opens).toContain(accountProjectionDatabase(other))
        expect(accountProjectionDatabase(other)).not.toBe(projectionDatabase)
      }),
  )

  it.live(
    "a projection failure after the journal commit stays visible and never duplicates",
    () =>
      Effect.gen(function* () {
        const tracked = trackingFactory()
        const account = { serverUrl: uniqueServer(), userId: "failure" }
        const platform = makePlatform()
        const { projection, scope } = yield* openOwner(
          account,
          trackedLayer(tracked.factory),
        )
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const owner = BrowserReplica.Owner.of({
          userId: account.userId,
          platform: platform.platformFor(account),
        })
        const { rows, write } = openAtomGraph(owner, projection)
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()))
        registry.mount(rows)
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(registry.get(rows))).toBe(true),
          ),
        )

        registry.set(write, BookmarkRow.set(bookmark("fox", 4)).payload)
        yield* AtomRegistry.getResult(registry, write, settled)

        // Kill the live projection connection, then commit a second journal
        // entry. The durable commit must survive; only the projection fails.
        tracked.close(accountProjectionDatabase(account))
        registry.set(write, BookmarkRow.set(bookmark("wolf", 5)).payload)
        yield* AtomRegistry.getResult(registry, write, settled)

        const journal = platform.journalFor(
          resolveReplicaAddress(
            BookmarksDescriptor.resource.journalDatabase(account.userId),
            account,
          ).database,
        )
        const entries = yield* journal.entries
        expect(
          entries.filter((entry) => entry.primaryKey === "wolf"),
        ).toHaveLength(1)
        expect(entries).toHaveLength(2)

        // The mounted query must fail with its typed read error rather than
        // keep serving healthy rows or surface the closed connection as a die.
        yield* eventually(
          check(() => {
            const result = registry.get(rows)
            expect(AsyncResult.isFailure(result)).toBe(true)
            if (!AsyncResult.isFailure(result)) return
            expect(result.cause.reasons.some(Cause.isDieReason)).toBe(false)
            const error = Cause.findErrorOption(result.cause)
            expect(error._tag).toBe("Some")
            if (error._tag === "Some") {
              expect(Schema.is(ProjectionReadError)(error.value)).toBe(true)
              expect(error.value).toMatchObject({
                _tag: "ProjectionError",
                operation: "read",
              })
              if (error.value._tag === "ProjectionError") {
                expect(error.value.cause).toBeInstanceOf(DOMException)
                if (error.value.cause instanceof DOMException)
                  expect(error.value.cause.name).toBe("InvalidStateError")
              }
            }
          }),
        )
      }),
  )

  it.live(
    "a typed projection read failure stays a typed query error, not an empty map",
    () =>
      Effect.gen(function* () {
        const account = { serverUrl: uniqueServer(), userId: "typed-failure" }
        const platform = makePlatform()
        const namespace = bookmarkStoreIdFor(account.userId)
        const database = accountProjectionDatabase(account)
        const { projection, scope } = yield* openOwner(account, fakeIndexedDb)
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const owner = BrowserReplica.Owner.of({
          userId: account.userId,
          platform: platform.platformFor(account),
        })
        const first = openAtomGraph(owner, projection)
        const firstRegistry = AtomRegistry.make()
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => firstRegistry.dispose()),
        )
        firstRegistry.mount(first.rows)
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(firstRegistry.get(first.rows))).toBe(
              true,
            ),
          ),
        )
        firstRegistry.set(
          first.write,
          BookmarkRow.set(bookmark("fox", 7)).payload,
        )
        yield* AtomRegistry.getResult(firstRegistry, first.write, settled)
        const journal = platform.journalFor(
          resolveReplicaAddress(
            BookmarksDescriptor.resource.journalDatabase(account.userId),
            account,
          ).database,
        )
        const journalBefore = (yield* journal.entries).map(
          (entry) => entry.idString,
        )
        yield* deleteMeta(database, namespace)

        // A fresh materializer sees the durable rows and progress without
        // metadata: the read is a typed repair failure, not healthy empty rows.
        const second = openAtomGraph(owner, projection)
        const secondRegistry = AtomRegistry.make()
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => secondRegistry.dispose()),
        )
        secondRegistry.mount(second.rows)
        yield* eventually(
          check(() => {
            const result = secondRegistry.get(second.rows)
            expect(AsyncResult.isFailure(result)).toBe(true)
            if (!AsyncResult.isFailure(result)) return
            expect(result.cause.reasons.some(Cause.isDieReason)).toBe(false)
            const error = Cause.findErrorOption(result.cause)
            expect(error._tag).toBe("Some")
            if (error._tag === "Some") {
              expect(Schema.is(ProjectionReadError)(error.value)).toBe(true)
              expect(error.value).toMatchObject({
                _tag: "ProjectionRepairRequired",
                reason: "materialization",
              })
            }
            const squashed = Cause.squash(result.cause)
            expect(Schema.is(ProjectionReadError)(squashed)).toBe(true)
            expect(squashed).toMatchObject({
              _tag: "ProjectionRepairRequired",
              reason: "materialization",
            })
          }),
        )

        // The same mounted query recovers after the explicit rebuild, and the
        // durable journal keeps its exact entry identities.
        secondRegistry.set(second.rebuild, undefined)
        yield* AtomRegistry.getResult(secondRegistry, second.rebuild, settled)
        yield* eventually(
          check(() =>
            expect(secondRegistry.get(second.rows)).toMatchObject({
              _tag: "Success",
              value: new Map([["fox", bookmark("fox", 7)]]),
            }),
          ),
        )
        expect((yield* journal.entries).map((entry) => entry.idString)).toEqual(
          journalBefore,
        )
      }),
  )

  it.live(
    "account runtime memoizes one lazy projection with the injected native factory",
    () =>
      Effect.gen(function* () {
        const tracked = trackingFactory()
        const platform = makePlatform()
        const atoms = makeReplicaAtoms(accountPlatformFor(platform), {
          indexedDb: trackedLayer(tracked.factory),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()))
        const account = { serverUrl: uniqueServer(), userId: "rooted" }
        const accountAtom = atoms.accountRuntime(accountKey(account))
        registry.mount(accountAtom)
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(registry.get(accountAtom))).toBe(true),
          ),
        )
        const context = registry.get(accountAtom)
        if (!AsyncResult.isSuccess(context))
          return yield* Effect.die(new Error("account runtime did not build"))
        const runtime = Context.get(context.value, AccountRuntime)
        const database = accountProjectionDatabase(account)
        // Construction is lazy: the account runtime creation opened nothing.
        expect(tracked.opens).not.toContain(database)

        const owner = BrowserReplica.Owner.of({
          userId: runtime.account.userId,
          platform: runtime.platform,
        })
        const first = openAtomGraph(owner, runtime.projection)
        const second = openAtomGraph(owner, runtime.projection)
        const firstRegistry = AtomRegistry.make()
        const secondRegistry = AtomRegistry.make()
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            firstRegistry.dispose()
            secondRegistry.dispose()
          }),
        )
        firstRegistry.mount(first.rows)
        secondRegistry.mount(second.rows)
        yield* eventually(
          check(() => {
            expect(AsyncResult.isSuccess(firstRegistry.get(first.rows))).toBe(
              true,
            )
            expect(AsyncResult.isSuccess(secondRegistry.get(second.rows))).toBe(
              true,
            )
          }),
        )
        expect(tracked.opens.filter((name) => name === database)).toHaveLength(
          1,
        )

        const other = { serverUrl: account.serverUrl, userId: "rooted-other" }
        const otherAtom = atoms.accountRuntime(accountKey(other))
        registry.mount(otherAtom)
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(registry.get(otherAtom))).toBe(true),
          ),
        )
        const otherContext = registry.get(otherAtom)
        if (!AsyncResult.isSuccess(otherContext))
          return yield* Effect.die(new Error("other runtime did not build"))
        const otherRuntime = Context.get(otherContext.value, AccountRuntime)
        expect(otherRuntime.projection).not.toBe(runtime.projection)
        expect(accountProjectionDatabase(other)).not.toBe(database)
        expect(
          (yield* otherRuntime.projection.acquire).databaseVersion,
        ).toBeGreaterThan(0)
        expect(tracked.opens).toContain(accountProjectionDatabase(other))
      }),
  )

  it.live("pending uploads are retained across a local rebuild", () =>
    Effect.gen(function* () {
      const account = { serverUrl: uniqueServer(), userId: "pending" }
      const platform = makePlatform()
      const { projection, scope } = yield* openOwner(account, fakeIndexedDb)
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const owner = BrowserReplica.Owner.of({
        userId: account.userId,
        platform: platform.platformFor(account),
      })
      const replicaScope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(replicaScope, Exit.void))
      const context = yield* Layer.buildWithScope(
        BookmarksReplica.layer.pipe(
          Layer.provide(Layer.succeed(BrowserReplica.Owner, owner)),
          Layer.provide(projectionLayer(projection)),
        ),
        replicaScope,
      )
      const space = yield* Context.get(context, BrowserReplica.Service).space(
        BookmarksDescriptor.resource.make(account.userId),
      )
      yield* space.mutate(
        WriteBookmark,
        BookmarkRow.set(bookmark("fox", 6)).payload,
      )
      const journal = platform.journalFor(
        resolveReplicaAddress(
          BookmarksDescriptor.resource.journalDatabase(account.userId),
          account,
        ).database,
      )
      const before = yield* journal.entries
      yield* BookmarkProjection.rebuild.pipe(Effect.provide(context))
      const after = yield* journal.entries
      expect(after.map((entry) => entry.idString)).toEqual(
        before.map((entry) => entry.idString),
      )
      expect(after).toHaveLength(1)
      // The rebuild still derives the same row from the journal.
      const rows = yield* BookmarkProjection.all.pipe(Effect.provide(context))
      expect(rows).toMatchObject([{ characterId: "fox" }])
    }),
  )

  it.live(
    "a warm persistent bookmark replica hydrates no row and reports the raw journal",
    () =>
      Effect.gen(function* () {
        const account = { serverUrl: uniqueServer(), userId: "warm" }
        const platform = makePlatform()
        const database = resolveReplicaAddress(
          BookmarksDescriptor.resource.journalDatabase(account.userId),
          account,
        ).database
        const journal = platform.journalFor(database)
        const seeded = Array.from({ length: 100 }, (_, index) =>
          bookmark(`c${index}`, index + 1),
        )
        yield* Effect.forEach(
          seeded,
          (row) =>
            journal.write({
              event: BookmarkRow.tag,
              primaryKey: row.characterId,
              payload: encodeBookmark(BookmarkRow.set(row).payload),
              effect: () => Effect.void,
            }),
          { discard: true },
        )
        const seededIds = (yield* journal.entries).map(
          (entry) => entry.idString,
        )
        const store = BookmarksDescriptor.resource.make(account.userId)

        const { projection, scope } = yield* openOwner(account, fakeIndexedDb)
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const owner = BrowserReplica.Owner.of({
          userId: account.userId,
          platform: platform.platformFor(account),
        })
        const openReplica = () =>
          Effect.gen(function* () {
            const replicaScope = yield* Scope.make()
            const context = yield* Layer.buildWithScope(
              BookmarksReplica.layer.pipe(
                Layer.provide(Layer.succeed(BrowserReplica.Owner, owner)),
                Layer.provide(projectionLayer(projection)),
              ),
              replicaScope,
            )
            const controls = Context.get(context, BrowserReplica.Controls)
            const diagnostics = yield* controls.diagnostics
            const space = yield* Context.get(
              context,
              BrowserReplica.Service,
            ).space(store)
            return { context, diagnostics, space, replicaScope }
          })

        const first = yield* openReplica()
        const firstBoot = first.diagnostics.recentEvents.find(
          (event) => event.event === "boot",
        )
        expect(firstBoot?.summary).toContain("no volatile replay")
        expect(firstBoot?.summary).toContain(
          "structured rows from the cached projection",
        )
        expect(firstBoot?.summary).not.toContain("rebuilt from")
        expect(first.diagnostics.journalEntries).toBe(100)
        const hydrated = yield* first.space.query(ReadBookmarks, undefined)
        expect(hydrated.size).toBe(100)
        expect(hydrated.get("c7")).toEqual(seeded[7])
        // Opening and hydrating never rewrites the durable journal.
        expect((yield* journal.entries).map((entry) => entry.idString)).toEqual(
          seededIds,
        )

        // A live local commit still validates, appends and materializes.
        const local = bookmark("local", 500)
        yield* first.space.mutate(WriteBookmark, BookmarkRow.set(local).payload)
        expect(
          (yield* first.space.query(ReadBookmarks, undefined)).get("local"),
        ).toEqual(local)
        expect(yield* journal.entries).toHaveLength(101)
        yield* Scope.close(first.replicaScope, Exit.void)

        // A warm projection still replays no row and serves journal-derived data.
        const warm = yield* openReplica()
        yield* Effect.addFinalizer(() =>
          Scope.close(warm.replicaScope, Exit.void),
        )
        const warmBoot = warm.diagnostics.recentEvents.find(
          (event) => event.event === "boot",
        )
        expect(warmBoot?.summary).toContain("no volatile replay")
        expect(warm.diagnostics.journalEntries).toBe(101)
        const rows = yield* warm.space.query(ReadBookmarks, undefined)

        // Independent in-memory cold oracle over the same durable journal.
        const oracleScope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(oracleScope, Exit.void))
        const oracleContext = yield* Layer.buildWithScope(
          BookmarksReplica.layerMemory(
            Layer.succeed(BrowserReplica.Owner, {
              userId: account.userId,
              platform: platform.platformFor(account),
            }),
          ),
          oracleScope,
        )
        const oracle = yield* Context.get(
          oracleContext,
          BrowserReplica.Service,
        ).space(store)
        expect(rows).toEqual(yield* oracle.query(ReadBookmarks, undefined))
        expect(rows.get("local")).toEqual(local)
        expect(rows.get("c42")).toEqual(seeded[42])
      }),
  )
})
