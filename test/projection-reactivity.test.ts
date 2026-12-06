import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal, EventLogMessage, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Queue from "effect/Queue"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import { vi } from "vitest"
import { BookmarkCompaction } from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Definition from "../src/replication/Definition.ts"
import {
  ProgressTable,
  ProjectionError,
  ProjectionMetaTable,
  ProjectionResetTable,
  digestRows,
  makeProjection,
  type ProjectionDomain,
  type ProjectionReactivityKeys,
  type ProjectionService,
} from "../src/replication/Projection.ts"
import { makeProjectionDatabase } from "../src/replication/ProjectionDatabase.ts"
import * as Query from "../src/replication/Query.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let counter = 0
const unique = (label: string) =>
  `p04-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

const eventually = <A, E, R>(effect: Effect.Effect<A, E, R>, timeout = 4_000) =>
  Effect.retry(effect, {
    schedule: Schedule.spaced("10 millis"),
    times: Math.ceil(timeout / 10),
  })

const waitUntil = (predicate: () => boolean) =>
  eventually(
    Effect.suspend(() =>
      predicate() ? Effect.void : Effect.fail("not yet"),
    ).pipe(Effect.mapError(() => new Error("condition not met"))),
  )

const storeId = EventLogMessage.StoreId.make("test-row:resource")

interface Row {
  readonly id: string
  readonly value: string
}

const table = IndexedDbTable.make({
  name: "react-row",
  schema: Schema.Struct({ id: Schema.String, value: Schema.String }),
  keyPath: "id",
})

const version = IndexedDbVersion.make(
  table,
  ProgressTable,
  ProjectionMetaTable,
  ProjectionResetTable,
)

const schema = IndexedDbDatabase.make(version, (api) =>
  Effect.gen(function* () {
    yield* api.createObjectStore(table.tableName)
    yield* api.createObjectStore(ProgressTable.tableName)
    yield* api.createIndex(ProgressTable.tableName, "byNamespace")
    yield* api.createObjectStore(ProjectionMetaTable.tableName)
    yield* api.createObjectStore(ProjectionResetTable.tableName)
  }),
)

const makeDomain = (options: { readonly failOnWrite?: Set<string> } = {}) => {
  const domain: ProjectionDomain<
    typeof version,
    Row,
    { readonly key: string }
  > = {
    schemaVersion: 1,
    stores: [
      {
        table: table.tableName,
        clear: (qb, namespace) =>
          qb
            .from(table.tableName)
            .delete()
            .equals(namespace)
            .pipe(Effect.orDie),
      },
    ],
    isRelevant: (entry) => entry.event === "ReactRow.v1",
    prepare: ({ entry }) => Effect.succeed({ key: entry.primaryKey }),
    write: ({ qb, prepared }) =>
      Effect.gen(function* () {
        yield* qb
          .from(table.tableName)
          .upsert({ id: prepared.key, value: prepared.key })
          .pipe(
            Effect.mapError(
              (cause) => new ProjectionError({ operation: "apply", cause }),
            ),
          )
        if (options.failOnWrite?.has(prepared.key))
          return yield* Effect.fail(
            new ProjectionError({
              operation: "apply",
              cause: new Error("write failed after upsert"),
            }),
          )
      }),
    read: (qb) =>
      qb
        .from(table.tableName)
        .select()
        .pipe(
          Effect.mapError(
            (cause) => new ProjectionError({ operation: "read", cause }),
          ),
        ),
    integrity: (qb) =>
      qb
        .from(table.tableName)
        .select()
        .pipe(
          Effect.map((rows) => ({
            rowCount: rows.length,
            rowDigest: digestRows(
              rows.map((row) => [row.id, row.value] as const),
            ),
          })),
          Effect.mapError(
            (cause) => new ProjectionError({ operation: "integrity", cause }),
          ),
        ),
    reactivityKeys: (entries): ProjectionReactivityKeys => ({
      [table.tableName]: entries.map((entry) => entry.primaryKey),
    }),
  }
  return domain
}

const owner =
  (indexedDbLayer = fakeIndexedDb) =>
  (database: string) =>
    makeProjectionDatabase({ database, schema, indexedDb: indexedDbLayer })

const projection = (
  journal: EventJournal.EventJournal["Service"],
  options: {
    readonly database: string
    readonly journalDatabase?: string
    readonly domain?: ReturnType<typeof makeDomain>
  },
) =>
  Effect.gen(function* () {
    const database = yield* owner()(options.database)
    return yield* makeProjection(options.domain ?? makeDomain(), {
      database,
      journalDatabase: options.journalDatabase ?? `${options.database}-j`,
      storeId,
      journal: () => Layer.succeed(EventJournal.EventJournal, journal),
    })
  })

const writeRows = (
  journal: EventJournal.EventJournal["Service"],
  ids: readonly [string, ...Array<string>],
) => {
  const entries = ids.map((id) => ({
    event: "ReactRow.v1",
    primaryKey: id,
    payload: new Uint8Array([id.length]),
  }))
  const [first, ...rest] = entries as [
    (typeof entries)[number],
    ...Array<(typeof entries)[number]>,
  ]
  return journal.writeMany({
    entries: [first, ...rest],
    effect: () => Effect.void,
  })
}

/** Controllable stand-in with real BroadcastChannel delivery semantics. */
class TestChannel extends EventTarget {
  static readonly registry = new Map<string, Set<TestChannel>>()
  static readonly posted: Array<{ name: string; message: unknown }> = []
  static readonly suppressed = new Set<string>()
  static reset() {
    TestChannel.registry.clear()
    TestChannel.posted.length = 0
    TestChannel.suppressed.clear()
  }
  static suppress(name: string) {
    TestChannel.suppressed.add(name)
  }
  static resume(name: string) {
    TestChannel.suppressed.delete(name)
  }
  static broadcast(name: string, message: unknown) {
    for (const channel of TestChannel.registry.get(name) ?? [])
      channel.deliver(message)
  }
  static instances(name: string) {
    return TestChannel.registry.get(name)?.size ?? 0
  }
  readonly listeners = new Map<unknown, (event: MessageEvent) => void>()
  closed = false
  constructor(readonly name: string) {
    super()
    let set = TestChannel.registry.get(name)
    if (set === undefined) {
      set = new Set()
      TestChannel.registry.set(name, set)
    }
    set.add(this)
  }
  override addEventListener(
    type: string,
    listener: EventListenerOrEventListenerObject | null,
  ) {
    if (type !== "message" || listener === null) return
    const handler =
      typeof listener === "function"
        ? (listener as (event: MessageEvent) => void)
        : (event: MessageEvent) => listener.handleEvent(event)
    this.listeners.set(listener, handler)
  }
  override removeEventListener(
    type: string,
    listener: EventListenerOrEventListenerObject | null,
  ) {
    if (type === "message" && listener !== null) this.listeners.delete(listener)
  }
  postMessage(message: unknown) {
    TestChannel.posted.push({ name: this.name, message })
    if (TestChannel.suppressed.has(this.name)) return
    for (const channel of TestChannel.registry.get(this.name) ?? [])
      if (channel !== this && !channel.closed)
        queueMicrotask(() => channel.deliver(message))
  }
  deliver(message: unknown) {
    if (this.closed) return
    const event = { data: message } as MessageEvent
    for (const handler of this.listeners.values())
      queueMicrotask(() => {
        if (!this.closed) handler(event)
      })
  }
  close() {
    this.closed = true
    TestChannel.registry.get(this.name)?.delete(this)
  }
}

const useTestChannel = Effect.acquireRelease(
  Effect.sync(() => {
    TestChannel.reset()
    vi.stubGlobal("BroadcastChannel", TestChannel)
  }),
  () =>
    Effect.sync(() => {
      vi.unstubAllGlobals()
      TestChannel.reset()
    }),
)

/**
 * Install the controllable BroadcastChannel for one test, removing it at the
 * test scope's release.
 */
const withChannel = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R | Scope.Scope> =>
  Effect.gen(function* () {
    yield* useTestChannel
    return yield* effect
  })

const projectionChannel = (database: string) =>
  `effect-projection-hints:${database}`

const observe = <A, E>(
  service: ProjectionService<Row>,
  tableName: string,
  read: Effect.Effect<A, E>,
  counter: { value: number },
): Stream.Stream<A, E> =>
  service.observeCollection(
    tableName,
    Effect.suspend(() => {
      counter.value += 1
      return read
    }),
  )

const entityObservation = (
  service: ProjectionService<Row>,
  id: string,
  counter: { value: number },
) =>
  service.observeEntity(
    table.tableName,
    id,
    Effect.suspend(() => {
      counter.value += 1
      return service.read
    }),
  )

const forkDrain = <A, E>(
  stream: Stream.Stream<A, E>,
): Effect.Effect<void, never, Scope.Scope> =>
  stream.pipe(Stream.runDrain, Effect.ignore, Effect.forkScoped, Effect.asVoid)

const forkRun = <E>(
  effect: Effect.Effect<void, E>,
): Effect.Effect<void, never, Scope.Scope> =>
  effect.pipe(Effect.ignore, Effect.forkScoped, Effect.asVoid)

describe("projection reactivity", () => {
  it.live("wakes the collection and only the changed entity", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const service = yield* projection(journal, {
        database: unique("keyed"),
      })
      yield* writeRows(journal, ["a", "b"])
      yield* service.reconcile
      expect(yield* service.read).toHaveLength(2)

      const collectionRuns = { value: 0 }
      const aRuns = { value: 0 }
      const bRuns = { value: 0 }
      yield* forkDrain(
        observe(service, table.tableName, service.read, collectionRuns),
      )
      yield* forkDrain(entityObservation(service, "a", aRuns))
      yield* forkDrain(entityObservation(service, "b", bRuns))
      yield* waitUntil(
        () =>
          collectionRuns.value === 1 && aRuns.value === 1 && bRuns.value === 1,
      )

      yield* writeRows(journal, ["a"])
      yield* service.reconcile
      yield* waitUntil(() => collectionRuns.value === 2 && aRuns.value === 2)
      // Invalidation is delivered asynchronously; give an unrelated entity
      // time to (incorrectly) wake before asserting it did not.
      yield* Effect.sleep("60 millis")
      expect(bRuns.value).toBe(1)
      expect(collectionRuns.value).toBe(2)
    }).pipe(withChannel),
  )

  it.live("coarse recovery wakes every collection and observed entity", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("coarse")
      const service = yield* projection(journal, { database })
      yield* service.reconcile
      const collectionRuns = { value: 0 }
      const aRuns = { value: 0 }
      const bRuns = { value: 0 }
      yield* forkDrain(
        observe(service, table.tableName, service.read, collectionRuns),
      )
      yield* forkDrain(entityObservation(service, "a", aRuns))
      yield* forkDrain(entityObservation(service, "b", bRuns))
      yield* waitUntil(
        () =>
          collectionRuns.value === 1 && aRuns.value === 1 && bRuns.value === 1,
      )
      // An external tab commits rows against the shared database without this
      // tab applying anything or receiving a hint.
      const other = yield* projection(journal, { database })
      yield* writeRows(journal, ["a"])
      yield* other.reconcile
      expect(aRuns.value).toBe(1)
      yield* service.recheck
      yield* waitUntil(
        () =>
          collectionRuns.value === 2 && aRuns.value === 2 && bRuns.value === 2,
      )
    }).pipe(withChannel),
  )

  it.live(
    "lifecycle recheck materializes a journal committed before projection",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = unique("journal-first")
        const service = yield* projection(journal, { database })
        yield* service.reconcile
        const collectionRuns = { value: 0 }
        yield* forkDrain(
          observe(service, table.tableName, service.read, collectionRuns),
        )
        yield* waitUntil(() => collectionRuns.value === 1)
        // The writer crashed after the journal commit and before materializing;
        // every notification was missed. The next lifecycle recheck must scan
        // the durable journal and materialize it.
        yield* writeRows(journal, ["a", "b"])
        yield* service.recheck
        yield* waitUntil(() => collectionRuns.value === 2)
        const rows = yield* service.read
        expect(rows.map((row) => row.id).sort()).toEqual(["a", "b"])
        expect((yield* service.status)._tag).toBe("ready")
      }).pipe(withChannel),
  )

  it.live("a failed keyed read stays live until the next invalidation", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const service = yield* projection(journal, {
        database: unique("failure"),
      })
      yield* service.reconcile
      let fail = true
      const runs = { value: 0 }
      const values: Array<Exit.Exit<ReadonlyArray<Row>, string>> = []
      yield* forkRun(
        service
          .observeCollection(
            table.tableName,
            Effect.suspend(() => {
              runs.value += 1
              return Effect.exit(
                fail ? Effect.fail("read failed" as const) : service.read,
              )
            }),
          )
          .pipe(
            Stream.runForEach((exit) => Effect.sync(() => values.push(exit))),
          ),
      )
      yield* waitUntil(() => runs.value === 1)
      expect(values[0]?._tag).toBe("Failure")
      fail = false
      yield* writeRows(journal, ["a"])
      yield* service.reconcile
      yield* waitUntil(
        () =>
          runs.value >= 2 && values.some((value) => value._tag === "Success"),
      )
      expect(values.at(-1)?._tag).toBe("Success")
    }).pipe(withChannel),
  )

  it.live("posts only after a successful commit and never on noop", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("post")
      const service = yield* projection(journal, { database })
      const channel = projectionChannel(database)
      const posts = () =>
        TestChannel.posted.filter((entry) => entry.name === channel)

      yield* service.reconcile
      expect(posts()).toHaveLength(0)

      yield* writeRows(journal, ["a"])
      yield* service.reconcile
      expect(posts()).toHaveLength(1)
      expect(posts()[0]?.message).toMatchObject({
        type: "projection",
        storeId,
        keys: { [`${storeId}:${table.tableName}`]: ["a"] },
        all: [],
      })

      yield* service.reconcile
      expect(posts()).toHaveLength(1)
    }).pipe(withChannel),
  )

  it.live("a failed transaction emits no committed notification", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("failed-tx")
      const service = yield* projection(journal, {
        database,
        domain: makeDomain({ failOnWrite: new Set(["a"]) }),
      })
      const channel = projectionChannel(database)
      const posts = () =>
        TestChannel.posted.filter((entry) => entry.name === channel)
      yield* writeRows(journal, ["a"])
      yield* service.reconcile
      expect((yield* service.status)._tag).toBe("failed")
      expect(posts()).toHaveLength(0)
      expect(yield* service.read.pipe(Effect.exit)).toMatchObject({
        _tag: "Failure",
      })
    }).pipe(withChannel),
  )

  it.live("reset fences post one coarse notification, not per phase", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("reset")
      const marker = { value: false }
      const gate = {
        request: Effect.sync(() => {
          marker.value = true
        }),
        scheduled: Effect.sync(() => marker.value),
      }
      const ownerDb = yield* owner()(database)
      const service = yield* makeProjection(makeDomain(), {
        database: ownerDb,
        journalDatabase: `${database}-j`,
        storeId,
        journal: () => Layer.succeed(EventJournal.EventJournal, journal),
        resetGate: gate,
      })
      const channel = projectionChannel(database)
      const posts = () =>
        TestChannel.posted.filter((entry) => entry.name === channel)
      yield* service.reconcile
      yield* writeRows(journal, ["a"])
      yield* service.reconcile
      const before = posts().length
      yield* service.reset
      expect(posts().length).toBe(before + 1)
      expect(posts().at(-1)?.message).toMatchObject({
        type: "projection",
        storeId,
        keys: {},
        all: [`${storeId}:${table.tableName}`],
      })
      // A repeated reset reuses `requested`; it must not fence or post again.
      yield* service.reset
      expect(posts().length).toBe(before + 1)
    }).pipe(withChannel),
  )

  it.live("receiver invalidates without echoing or reposting", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("receiver")
      const service = yield* projection(journal, { database })
      yield* service.reconcile
      const collectionRuns = { value: 0 }
      yield* forkDrain(
        observe(service, table.tableName, service.read, collectionRuns),
      )
      yield* waitUntil(() => collectionRuns.value === 1)
      const channel = projectionChannel(database)
      const postsBefore = TestChannel.posted.filter(
        (entry) => entry.name === channel,
      ).length
      TestChannel.broadcast(channel, {
        type: "projection",
        storeId,
        keys: { [`${storeId}:${table.tableName}`]: ["a"] },
        all: [],
      })
      yield* waitUntil(() => collectionRuns.value === 2)
      expect(
        TestChannel.posted.filter((entry) => entry.name === channel).length,
      ).toBe(postsBefore)
    }).pipe(withChannel),
  )

  it.live("ignores malformed, foreign-store, and foreign-prefix hints", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("filter")
      const service = yield* projection(journal, { database })
      yield* service.reconcile
      const runs = { value: 0 }
      yield* forkDrain(observe(service, table.tableName, service.read, runs))
      yield* waitUntil(() => runs.value === 1)
      const channel = projectionChannel(database)
      TestChannel.broadcast(channel, { type: "nope" })
      TestChannel.broadcast(channel, {
        type: "projection",
        storeId: "other:resource",
        keys: { [`${storeId}:${table.tableName}`]: ["a"] },
        all: [],
      })
      TestChannel.broadcast(channel, {
        type: "projection",
        storeId,
        keys: { "other:table": ["a"] },
        all: ["other:table"],
      })
      yield* Effect.sleep("60 millis")
      expect(runs.value).toBe(1)
    }).pipe(withChannel),
  )

  it.live("a hint before open is ignored and does not open the database", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("before-open")
      const service = yield* projection(journal, { database })
      const channel = projectionChannel(database)
      TestChannel.broadcast(channel, {
        type: "projection",
        storeId,
        keys: { [`${storeId}:${table.tableName}`]: ["a"] },
        all: [],
      })
      yield* Effect.sleep("30 millis")
      // Recovery is lifecycle-driven: the first read opens and materializes.
      yield* writeRows(journal, ["a"])
      yield* service.recheck
      expect(yield* service.read).toHaveLength(1)
    }).pipe(withChannel),
  )

  it.live("scope close unregisters the listener and stops wakes", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("scope")
      const scope = yield* Scope.make()
      const service = yield* projection(journal, { database }).pipe(
        Effect.provideService(Scope.Scope, scope),
      )
      yield* service.reconcile
      const runs = { value: 0 }
      const stream = observe(service, table.tableName, service.read, runs)
      yield* forkDrain(stream).pipe(Effect.provideService(Scope.Scope, scope))
      yield* waitUntil(() => runs.value === 1)
      const channel = projectionChannel(database)
      expect(TestChannel.instances(channel)).toBeGreaterThan(0)
      yield* Scope.close(scope, Exit.void)
      expect(TestChannel.instances(channel)).toBe(0)
      TestChannel.broadcast(channel, {
        type: "projection",
        storeId,
        keys: { [`${storeId}:${table.tableName}`]: ["a"] },
        all: [],
      })
      yield* Effect.sleep("50 millis")
      expect(runs.value).toBe(1)
    }).pipe(withChannel),
  )

  it.live("a different account database channel cannot wake this query", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = unique("account-a")
      const other = unique("account-b")
      const service = yield* projection(journal, { database })
      const serviceOther = yield* projection(journal, { database: other })
      yield* service.reconcile
      yield* serviceOther.reconcile
      const runs = { value: 0 }
      const otherRuns = { value: 0 }
      yield* forkDrain(observe(service, table.tableName, service.read, runs))
      yield* forkDrain(
        observe(serviceOther, table.tableName, serviceOther.read, otherRuns),
      )
      yield* waitUntil(() => runs.value === 1 && otherRuns.value === 1)
      TestChannel.broadcast(projectionChannel(database), {
        type: "projection",
        storeId,
        keys: { [`${storeId}:${table.tableName}`]: ["a"] },
        all: [],
      })
      yield* waitUntil(() => runs.value === 2)
      expect(otherRuns.value).toBe(1)
    }).pipe(withChannel),
  )

  it.live(
    "concurrent invalidations coalesce without losing the latest read",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = unique("race")
        const service = yield* projection(journal, { database })
        yield* writeRows(journal, ["b"])
        yield* service.reconcile
        const gate = yield* Queue.unbounded<void>()
        const runs = { value: 0 }
        const values: Array<ReadonlyArray<Row>> = []
        yield* forkRun(
          service
            .observeCollection(
              table.tableName,
              Effect.suspend(() => {
                runs.value += 1
                const run = runs.value
                const read = service.read
                return run === 1 ? Effect.andThen(Queue.take(gate), read) : read
              }),
            )
            .pipe(
              Stream.runForEach((rows) => Effect.sync(() => values.push(rows))),
            ),
        )
        yield* waitUntil(() => runs.value === 1)
        // Invalidate while the first read is still gated. The native query
        // queues exactly one rerun; the final value must be the post-commit rows.
        yield* writeRows(journal, ["a"])
        yield* service.reconcile
        yield* Queue.offer(gate, undefined)
        yield* waitUntil(
          () => runs.value >= 2 && (values.at(-1)?.length ?? 0) === 2,
        )
        expect(
          values
            .at(-1)
            ?.map((row) => row.id)
            .sort(),
        ).toEqual(["a", "b"])
      }).pipe(withChannel),
  )

  it.live(
    "a remote projection hint wakes the coarse fallback and only its keyed entity",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = unique("remote-coarse")
        const a = yield* projection(journal, { database })
        const b = yield* projection(journal, { database })
        yield* a.reconcile
        yield* b.reconcile
        const channel = projectionChannel(database)
        const posts = () =>
          TestChannel.posted.filter((entry) => entry.name === channel).length

        const collectionRuns = { value: 0 }
        const aRuns = { value: 0 }
        const bRuns = { value: 0 }
        const coarseRuns = { value: 0 }
        yield* forkDrain(observe(a, table.tableName, a.read, collectionRuns))
        yield* forkDrain(entityObservation(a, "a", aRuns))
        yield* forkDrain(entityObservation(a, "b", bRuns))
        // The unregistered ordinary-query fallback a future query would use.
        yield* forkRun(
          a.changes.pipe(
            Stream.mapEffect(() => a.read),
            Stream.runForEach(() => Effect.sync(() => (coarseRuns.value += 1))),
          ),
        )
        yield* waitUntil(
          () =>
            collectionRuns.value === 1 &&
            aRuns.value === 1 &&
            bRuns.value === 1 &&
            coarseRuns.value === 1,
        )
        const coarseBefore = coarseRuns.value
        const postsBefore = posts()

        yield* writeRows(journal, ["a"])
        yield* b.reconcile
        yield* waitUntil(
          () =>
            collectionRuns.value === 2 &&
            aRuns.value === 2 &&
            coarseRuns.value > coarseBefore,
        )
        yield* Effect.sleep("60 millis")
        expect(bRuns.value).toBe(1)
        // Exactly the writer's post: the receiver did not echo or repost.
        expect(posts()).toBe(postsBefore + 1)
        // The receiver only invalidated; it applied nothing.
        expect(yield* a.status).toMatchObject({
          _tag: "ready",
          appliedEntries: 0,
        })
        expect(yield* b.status).toMatchObject({
          _tag: "ready",
          appliedEntries: 1,
        })
      }).pipe(withChannel),
  )

  // ---------------------------------------------------------------------------
  // Ordinary (unregistered) query atom over the same persistent database.
  // ---------------------------------------------------------------------------

  const RowList = Schema.Array(
    Schema.Struct({ id: Schema.String, value: Schema.String }),
  )

  const ReadRows = Query.make("ReadRows", { success: RowList })
  const ReadKeyed = Query.make("ReadKeyed", { success: RowList })

  const QueryDefinition = Definition.make({
    version: 1,
    models: [],
    mutations: [],
    queries: [ReadRows, ReadKeyed],
  })

  class Materialized extends Context.Service<
    Materialized,
    ProjectionService<Row>
  >()("P04Test/Materialized") {}

  const memoryPlatform = (
    journal: EventJournal.EventJournal["Service"],
  ): ReplicaPlatform => ({
    resolveAddress: replicaAddressForDatabase,
    journal: () => Layer.succeed(EventJournal.EventJournal, journal),
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    registerIdentity: () => Effect.void,
    withIdentityLock: (_account, effect) => effect,
    persistent: KeyValueStore.layerMemory,
    session: KeyValueStore.layerMemory,
    recoveryHints: Stream.empty,
  })

  const buildQueryGraph = (
    userId: string,
    journal: EventJournal.EventJournal["Service"],
    service: ProjectionService<Row>,
    runs: { unregistered: number; keyed: number },
  ) => {
    const read = (which: "unregistered" | "keyed") =>
      Effect.suspend(() => {
        runs[which] += 1
        return service.read
      })
    const handlers = Layer.mergeAll(
      ReadRows.toLayer(() => read("unregistered")),
      ReadKeyed.toLayer(() => read("keyed")),
    )
    const locals = Layer.mergeAll(
      Layer.succeed(Materialized, service),
      Layer.succeed(BrowserReplica.QueryObserver, {
        observe: (operation, _payload, effect) =>
          operation === ReadKeyed
            ? service.observeCollection(table.tableName, effect)
            : undefined,
      }),
    )
    return ReplicaAtom.make(
      BrowserReplica.layer(
        BrowserReplica.accountResource(
          Layer.succeed(BrowserReplica.Owner, {
            userId,
            platform: memoryPlatform(journal),
          }),
          {
            name: "rows",
            resource: BookmarksDescriptor.resource,
            compaction: BookmarkCompaction,
          },
        ),
        {
          name: "rows",
          definition: QueryDefinition,
          handlers,
          locals,
          changes: Effect.succeed(
            Stream.merge(service.changes, service.healthChanges),
          ),
        },
      ),
    )
  }

  const atomRows = (
    registry: AtomRegistry.AtomRegistry,
    atom: Atom.Atom<AsyncResult.AsyncResult<ReadonlyArray<Row>, unknown>>,
  ) => {
    const value = registry.get(atom)
    return value._tag === "Success" ? value.value : []
  }

  it.live(
    "an unregistered ordinary query sees remote hints and missed-hint recovery",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = unique("unregistered-query")
        const user = unique("user")
        const writer = yield* projection(journal, { database })
        const service = yield* projection(journal, { database })
        yield* writer.reconcile
        yield* service.reconcile
        const runs = { unregistered: 0, keyed: 0 }
        const graph = buildQueryGraph(user, journal, service, runs)
        const registry = yield* Effect.acquireRelease(
          Effect.sync(() => AtomRegistry.make()),
          (value) => Effect.sync(() => value.dispose()),
        )
        const unregistered = graph.query(
          BookmarksDescriptor.resource.make(user),
          ReadRows,
        )(undefined)
        const keyed = graph.query(
          BookmarksDescriptor.resource.make(user),
          ReadKeyed,
        )(undefined)
        registry.mount(unregistered)
        registry.mount(keyed)
        const ready = () =>
          atomRows(registry, unregistered).length > 0 &&
          atomRows(registry, keyed).length > 0
        const initial = { unregistered: runs.unregistered, keyed: runs.keyed }

        const channel = projectionChannel(database)
        const posts = () =>
          TestChannel.posted.filter((entry) => entry.name === channel).length
        const postsBefore = posts()

        // A peer commit: the keyed observer wakes through the registry, the
        // unregistered query through the coarse revision bump.
        yield* writeRows(journal, ["a"])
        yield* writer.reconcile
        yield* waitUntil(ready)
        expect(atomRows(registry, unregistered).map((row) => row.id)).toEqual([
          "a",
        ])
        expect(runs.unregistered).toBeGreaterThan(initial.unregistered)
        expect(runs.keyed).toBeGreaterThan(initial.keyed)
        expect(posts()).toBe(postsBefore + 1)
        expect(yield* service.status).toMatchObject({
          _tag: "ready",
          appliedEntries: 0,
        })

        // Suppress the projection channel: both atoms stay stale until the
        // lifecycle recheck compares durable identity.
        TestChannel.suppress(channel)
        yield* writeRows(journal, ["b"])
        yield* writer.reconcile
        yield* Effect.sleep("80 millis")
        expect(atomRows(registry, unregistered)).toHaveLength(1)
        expect(atomRows(registry, keyed)).toHaveLength(1)
        const stale = { unregistered: runs.unregistered, keyed: runs.keyed }
        yield* service.recheck
        yield* waitUntil(
          () =>
            atomRows(registry, unregistered).length === 2 &&
            atomRows(registry, keyed).length === 2,
        )
        expect(
          atomRows(registry, unregistered)
            .map((row) => row.id)
            .sort(),
        ).toEqual(["a", "b"])
        expect(runs.unregistered).toBeGreaterThan(stale.unregistered)
        expect(runs.keyed).toBeGreaterThan(stale.keyed)
        expect(yield* service.status).toMatchObject({
          _tag: "ready",
          appliedEntries: 0,
        })
      }).pipe(withChannel),
  )

  it.live(
    "coarse and keyed observations recover a failed read from health alone",
    () =>
      Effect.gen(function* () {
        const base = yield* EventJournal.makeMemory
        let failReads = true
        const journal = EventJournal.EventJournal.of({
          ...base,
          entries: Effect.suspend(() =>
            failReads
              ? Effect.fail(
                  new EventJournal.EventJournalError({
                    method: "entries",
                    cause: new Error("transient journal read failure"),
                  }),
                )
              : base.entries,
          ),
        })
        const user = unique("health-user")
        const database = unique("health")
        const writer = yield* projection(base, { database })
        const service = yield* projection(journal, { database })
        const runs = { unregistered: 0, keyed: 0 }
        const graph = buildQueryGraph(user, base, service, runs)
        const registry = yield* Effect.acquireRelease(
          Effect.sync(() => AtomRegistry.make()),
          (value) => Effect.sync(() => value.dispose()),
        )
        const unregistered = graph.query(
          BookmarksDescriptor.resource.make(user),
          ReadRows,
        )(undefined)
        const keyed = graph.query(
          BookmarksDescriptor.resource.make(user),
          ReadKeyed,
        )(undefined)
        registry.mount(unregistered)
        registry.mount(keyed)
        yield* waitUntil(
          () =>
            registry.get(unregistered)._tag === "Failure" &&
            registry.get(keyed)._tag === "Failure",
        )
        failReads = false
        yield* writer.reconcile
        yield* service.recheck
        yield* waitUntil(
          () =>
            registry.get(unregistered)._tag === "Success" &&
            registry.get(keyed)._tag === "Success",
        )
      }).pipe(withChannel),
  )

  it.live(
    "entity observation refcounts keep a shared id until the last scope closes",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = unique("entity-refcount")
        const a = yield* projection(journal, { database })
        const b = yield* projection(journal, { database })
        yield* a.reconcile
        yield* b.reconcile
        const first = yield* Scope.make()
        const second = yield* Scope.make()
        const firstRuns = { value: 0 }
        const secondRuns = { value: 0 }
        yield* forkDrain(entityObservation(a, "a", firstRuns)).pipe(
          Effect.provideService(Scope.Scope, first),
        )
        yield* forkDrain(entityObservation(a, "a", secondRuns)).pipe(
          Effect.provideService(Scope.Scope, second),
        )
        yield* waitUntil(() => firstRuns.value === 1 && secondRuns.value === 1)

        // A known change wakes both observers of the shared id.
        yield* writeRows(journal, ["a"])
        yield* b.reconcile
        yield* waitUntil(() => firstRuns.value === 2 && secondRuns.value === 2)

        // Closing one observer must not drop the id while another still holds it.
        yield* Scope.close(first, Exit.void)
        yield* writeRows(journal, ["a"])
        yield* b.reconcile
        yield* waitUntil(() => secondRuns.value === 3)
        expect(firstRuns.value).toBe(2)
        yield* Scope.close(second, Exit.void)

        // A surviving observation still receives a coarse external recovery
        // after the last reference to another id has been released.
        const survivorRuns = { value: 0 }
        yield* forkDrain(entityObservation(a, "b", survivorRuns))
        yield* waitUntil(() => survivorRuns.value === 1)
        const channel = projectionChannel(database)
        TestChannel.suppress(channel)
        yield* writeRows(journal, ["c"])
        yield* b.reconcile
        yield* Effect.sleep("60 millis")
        expect(survivorRuns.value).toBe(1)
        yield* a.recheck
        yield* waitUntil(() => survivorRuns.value === 2)
        expect(yield* a.status).toMatchObject({
          _tag: "ready",
          appliedEntries: 0,
        })
      }).pipe(withChannel),
  )
})
