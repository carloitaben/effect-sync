import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Atom from "effect/reactivity/Atom"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import * as Ref from "effect/Ref"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import { expectTypeOf } from "vitest"
import {
  BookmarkProjectionDomain,
  BookmarkProjectionTable,
  MaterializedBookmarks,
} from "../src/bookmarks/BookmarkProjection.ts"
import * as BookmarkProjectionReplica from "../src/bookmarks/BookmarkProjectionReplica.ts"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import {
  ProgressTable,
  ProjectionError,
  ProjectionMetaTable,
  ProjectionResetPending,
  ProjectionResetTable,
  digestRows,
  makeProjection,
  type ProjectionDomain,
  type ProjectionResetGate,
} from "../src/replication/Projection.ts"
import { makeProjectionDatabase } from "../src/replication/ProjectionDatabase.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import {
  resolveReplicaAddress,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"
import {
  AccountProjection,
  AccountProjectionSchema,
  makeAccountProjection,
} from "../src/sync/AccountProjection.ts"
import { makeJournalHintPoster } from "../src/sync/JournalHints.ts"

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

/** Fake IDB factory that records opens and wraps each connection's close. */
const trackingIndexedDb = () => {
  const opens: Array<string> = []
  const closes: Array<string> = []
  const factory = {
    open(name: string, version?: number) {
      opens.push(name)
      const request = indexedDB.open(name, version)
      request.addEventListener("success", () => {
        const db = request.result
        const close = db.close.bind(db)
        db.close = () => {
          closes.push(name)
          close()
        }
      })
      return request
    },
  } as unknown as IDBFactory
  return {
    layer: Layer.succeed(
      IndexedDb.IndexedDb,
      IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
    ),
    opens,
    closes,
  }
}

let counter = 0
const uniqueDatabase = (label: string) =>
  `p02-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

const eventually = <A, E, R>(effect: Effect.Effect<A, E, R>, timeout = 4_000) =>
  Effect.retry(effect, {
    schedule: Schedule.spaced("20 millis"),
    times: Math.ceil(timeout / 20),
  })

const storeId = EventLogMessage.StoreId.make("bookmarks:alice")

const bookmarkPayload = (bookmark: Bookmark) =>
  Schema.encodeSync(SchemaBinary.toCodec(BookmarkRow.payload))(
    BookmarkRow.set(bookmark).payload,
  )

const bookmark = (characterId: string, msecs = 0): Bookmark => ({
  characterId,
  createdAt: new Date(msecs),
})

const bookmarkOwner = (database: string) =>
  makeProjectionDatabase({
    database,
    schema: AccountProjectionSchema,
    indexedDb: fakeIndexedDb,
  })

const bookmarkProjection = (
  journal: EventJournal.EventJournal["Service"],
  database: string,
  journalDatabase: string,
  domain: typeof BookmarkProjectionDomain = BookmarkProjectionDomain,
) =>
  Effect.gen(function* () {
    return yield* makeProjection(domain, {
      database: yield* bookmarkOwner(database),
      journalDatabase,
      storeId,
      journal: () => Layer.succeed(EventJournal.EventJournal, journal),
    })
  })

const writeBookmark = (
  journal: EventJournal.EventJournal["Service"],
  [first, ...rest]: [Bookmark, ...Array<Bookmark>],
) =>
  journal.writeMany({
    entries: [
      {
        event: BookmarkRow.tag,
        primaryKey: first.characterId,
        payload: bookmarkPayload(first),
      },
      ...rest.map((bookmark) => ({
        event: BookmarkRow.tag,
        primaryKey: bookmark.characterId,
        payload: bookmarkPayload(bookmark),
      })),
    ],
    effect: () => Effect.void,
  })

/** Inspect the projection database directly, outside the service's health gate. */
const inspectBookmarks = (database: string) =>
  Effect.gen(function* () {
    const qb = yield* AccountProjectionSchema.getQueryBuilder
    return {
      rows: yield* BookmarkProjectionTable.read(qb, storeId),
      progress: yield* qb
        .from(ProgressTable.tableName)
        .select("byNamespace")
        .equals(storeId),
    }
  }).pipe(
    Effect.provide(
      AccountProjectionSchema.layer(database).pipe(
        Layer.provide(fakeIndexedDb),
      ),
    ),
  )

interface TestDomainOptions {
  /** Fail in `write` after the row upsert, so the transaction must roll back. */
  readonly failOnWrite?: Set<string>
  /** Die (defect, not typed failure) on the next N `prepare` calls. */
  readonly dieOnPrepare?: { remaining: number }
}

// A tiny non-bookmark domain to prove the seam owns transactions, progress,
// rollback, reopen semantics, and background-defect handling without
// bookmark-specific recovery code.
const makeTestDomain = (options: TestDomainOptions = {}) => {
  const table = IndexedDbTable.make({
    name: "test-row",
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
  let applied = 0
  const domain: ProjectionDomain<
    typeof version,
    { id: string; value: string },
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
    isRelevant: (entry) => entry.event === "TestRow.v1",
    prepare: ({ entry }) =>
      Effect.suspend(() => {
        applied += 1
        const die = options.dieOnPrepare
        if (die !== undefined && die.remaining > 0) {
          die.remaining -= 1
          return Effect.die(new Error("prepare defect"))
        }
        return Effect.succeed({ key: entry.primaryKey })
      }),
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
    read: (qb, _storeId) =>
      qb
        .from(table.tableName)
        .select()
        .pipe(
          Effect.mapError(
            (cause) => new ProjectionError({ operation: "read", cause }),
          ),
        ),
    integrity: (qb, _storeId) =>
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
    reactivityKeys: (entries) => ({
      [table.tableName]: entries.map((entry) => entry.primaryKey),
    }),
  }
  const inspect = (database: string) =>
    Effect.gen(function* () {
      const qb = yield* schema.getQueryBuilder
      return {
        rows: yield* qb.from(table.tableName).select(),
        progress: yield* qb
          .from(ProgressTable.tableName)
          .select("byNamespace")
          .equals(storeId),
      }
    }).pipe(
      Effect.provide(schema.layer(database).pipe(Layer.provide(fakeIndexedDb))),
    )
  return {
    domain,
    schema,
    write: (
      journal: EventJournal.EventJournal["Service"],
      [first, ...rest]: [string, ...Array<string>],
    ) =>
      journal.writeMany({
        entries: [
          {
            event: "TestRow.v1",
            primaryKey: first,
            payload: new Uint8Array([1]),
          },
          ...rest.map((key) => ({
            event: "TestRow.v1",
            primaryKey: key,
            payload: new Uint8Array([1]),
          })),
        ],
        effect: () => Effect.void,
      }),
    applied: () => applied,
    inspect,
  }
}

const testProjection = (
  domain: ProjectionDomain<any, { id: string; value: string }, any>,
  schema: Parameters<typeof makeProjectionDatabase>[0]["schema"],
  journal: EventJournal.EventJournal["Service"],
  database: string,
  journalDatabase: string = uniqueDatabase("journal"),
) =>
  Effect.gen(function* () {
    return yield* makeProjection(domain, {
      database: yield* makeProjectionDatabase({
        database,
        schema,
        indexedDb: fakeIndexedDb,
      }),
      journalDatabase,
      storeId,
      journal: () => Layer.succeed(EventJournal.EventJournal, journal),
    })
  })

describe("durable projection seam (fake IndexedDB)", () => {
  it.live("materializes only after the journal commits (gated write)", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("gated")
      const journalDatabase = uniqueDatabase("gated-journal")
      const entered = yield* Deferred.make<void>()
      const gate = yield* Deferred.make<void>()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* bookmarkProjection(
            journal,
            database,
            journalDatabase,
          )
          yield* projection.started
          const fiber = yield* journal
            .writeMany({
              entries: [
                {
                  event: BookmarkRow.tag,
                  primaryKey: "fox",
                  payload: bookmarkPayload(bookmark("fox", 1)),
                },
              ],
              effect: () =>
                Deferred.succeed(entered, undefined).pipe(
                  Effect.andThen(Deferred.await(gate)),
                ),
            })
            .pipe(Effect.forkScoped)
          yield* Deferred.await(entered)
          yield* projection.reconcile
          expect(yield* projection.read).toEqual([])
          yield* Deferred.succeed(gate, undefined)
          yield* Fiber.join(fiber)
          yield* projection.reconcile
          expect(yield* projection.read).toMatchObject([bookmark("fox", 1)])
          const inspected = yield* inspectBookmarks(database)
          expect(inspected.rows).toHaveLength(1)
          expect(inspected.progress).toHaveLength(1)
        }),
      )
    }),
  )

  it.live("a failed journal commit leaves no projection state", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("failed")
      const journalDatabase = uniqueDatabase("failed-journal")
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* bookmarkProjection(
            journal,
            database,
            journalDatabase,
          )
          yield* projection.started
          const result = yield* journal
            .writeMany({
              entries: [
                {
                  event: BookmarkRow.tag,
                  primaryKey: "fox",
                  payload: bookmarkPayload(bookmark("fox", 1)),
                },
              ],
              effect: () => Effect.fail(new Error("rejected")),
            })
            .pipe(Effect.exit)
          expect(Exit.isFailure(result)).toBe(true)
          yield* projection.reconcile
          expect(yield* projection.read).toEqual([])
          expect(yield* journal.entries).toEqual([])
          const inspected = yield* inspectBookmarks(database)
          expect(inspected.rows).toEqual([])
          expect(inspected.progress).toEqual([])
        }),
      )
    }),
  )

  it.live("rolls back rows and progress when write fails mid-transaction", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("rollback")
      const failing = new Set(["b"])
      const test = makeTestDomain({ failOnWrite: failing })
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* testProjection(
            test.domain,
            test.schema,
            journal,
            database,
          )
          yield* test.write(journal, ["a", "b"])
          yield* projection.reconcile
          expect((yield* projection.status)._tag).toBe("failed")
          // `a` was upserted inside the transaction before `b` failed; both
          // rows and progress must be absent.
          const failed = yield* test.inspect(database)
          expect(failed.rows).toEqual([])
          expect(failed.progress).toEqual([])
          failing.clear()
          yield* projection.reconcile
          expect((yield* projection.status)._tag).toBe("ready")
          const recovered = yield* test.inspect(database)
          expect(recovered.rows.map((row) => row.id).sort()).toEqual(["a", "b"])
          expect(recovered.progress).toHaveLength(2)
        }),
      )
    }),
  )

  it.live("reopen reads durable progress and does not repeat handlers", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("reopen")
      const journalDatabase = uniqueDatabase("reopen-journal")
      const test = makeTestDomain()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* testProjection(
            test.domain,
            test.schema,
            journal,
            database,
            journalDatabase,
          )
          yield* test.write(journal, ["a", "b"])
          yield* projection.reconcile
          expect(test.applied()).toBe(2)
        }),
      )
      const appliedBefore = test.applied()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* testProjection(
            test.domain,
            test.schema,
            journal,
            database,
            journalDatabase,
          )
          expect(yield* projection.read).toHaveLength(2)
          expect(test.applied()).toBe(appliedBefore)
        }),
      )
    }),
  )

  it.live(
    "a durable hint wakes a remote import; the raw journal does not",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = uniqueDatabase("remote")
        const journalDatabase = uniqueDatabase("remote-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const remoteEntry = new EventJournal.RemoteEntry({
          remoteSequence: 1,
          entry: new EventJournal.Entry({
            id: EventJournal.makeEntryIdUnsafe(),
            event: BookmarkRow.tag,
            primaryKey: "wolf",
            payload: bookmarkPayload(bookmark("wolf", 2)),
          }),
        })
        yield* Effect.scoped(
          Effect.gen(function* () {
            const projection = yield* bookmarkProjection(
              journal,
              database,
              journalDatabase,
            )
            yield* projection.started
            yield* journal.writeFromRemote({
              remoteId,
              entries: [remoteEntry],
              effect: () => Effect.void,
            })
            yield* Effect.sleep("50 millis")
            expect(yield* projection.read).toEqual([])
            const post = yield* makeJournalHintPoster(journalDatabase)
            yield* post
            yield* eventually(
              Effect.flatMap(projection.read, (rows) =>
                Effect.succeed(rows.length === 1),
              ).pipe(
                Effect.flatMap((ready) =>
                  ready ? Effect.void : Effect.fail("not yet"),
                ),
              ),
            )
            expect(yield* projection.read).toMatchObject([bookmark("wolf", 2)])
          }),
        )
      }),
  )

  it.live("no-op hints do not reapply materializers", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("noop")
      const journalDatabase = uniqueDatabase("noop-journal")
      let applied = 0
      const countingDomain: typeof BookmarkProjectionDomain = {
        ...BookmarkProjectionDomain,
        prepare: (input) =>
          BookmarkProjectionDomain.prepare(input).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                applied += 1
              }),
            ),
          ),
      }
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* bookmarkProjection(
            journal,
            database,
            journalDatabase,
            countingDomain,
          )
          yield* projection.started
          yield* writeBookmark(journal, [bookmark("fox", 1)])
          yield* projection.reconcile
          expect(applied).toBe(1)
          const post = yield* makeJournalHintPoster(journalDatabase)
          yield* post
          yield* Effect.sleep("50 millis")
          expect(applied).toBe(1)
          expect(yield* projection.read).toHaveLength(1)
        }),
      )
    }),
  )

  it.live(
    "resolves late older set/patch/remove with native EventRow semantics",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = uniqueDatabase("conflicts")
        const journalDatabase = uniqueDatabase("conflicts-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        let sequence = 0
        const remote = (
          msecs: number,
          write: {
            readonly event: string
            readonly payload: Schema.Schema.Type<typeof BookmarkRow.payload>
          },
        ) =>
          new EventJournal.RemoteEntry({
            remoteSequence: ++sequence,
            entry: new EventJournal.Entry({
              id: EventJournal.makeEntryIdUnsafe({ msecs }),
              event: write.event,
              primaryKey: "fox",
              payload: Schema.encodeSync(
                SchemaBinary.toCodec(BookmarkRow.payload),
              )(write.payload),
            }),
          })
        const importEntries = (
          entries: ReadonlyArray<EventJournal.RemoteEntry>,
        ) =>
          journal.writeFromRemote({
            remoteId,
            entries,
            effect: () => Effect.void,
          })
        yield* Effect.scoped(
          Effect.gen(function* () {
            const projection = yield* bookmarkProjection(
              journal,
              database,
              journalDatabase,
            )
            yield* projection.started
            // Newer set then newer patch first.
            yield* importEntries([
              remote(2_000, BookmarkRow.set(bookmark("fox", 2))),
              remote(
                3_000,
                BookmarkRow.patch("fox", { createdAt: new Date(3) }),
              ),
            ])
            yield* projection.reconcile
            expect(yield* projection.read).toMatchObject([bookmark("fox", 3)])
            // An older set arrives late; native conflicts keep the newer patch.
            yield* importEntries([
              remote(1_000, BookmarkRow.set(bookmark("fox", 1))),
            ])
            yield* projection.reconcile
            expect(yield* projection.read).toMatchObject([bookmark("fox", 3)])
            const inspected = yield* inspectBookmarks(database)
            expect(inspected.progress).toHaveLength(3)
            // A patch for a missing row is a no-op; remove is idempotent.
            yield* importEntries([
              remote(
                4_000,
                BookmarkRow.patch("ghost", { createdAt: new Date(4) }),
              ),
            ])
            yield* projection.reconcile
            expect(yield* projection.read).toMatchObject([bookmark("fox", 3)])
            // Removing a missing row is a no-op; removing the row deletes it.
            yield* importEntries([remote(5_000, BookmarkRow.remove("ghost"))])
            yield* projection.reconcile
            yield* importEntries([remote(6_000, BookmarkRow.remove("fox"))])
            yield* projection.reconcile
            expect(yield* projection.read).toEqual([])
          }),
        )
      }),
  )

  it.live("accounts with distinct database names do not share rows", () =>
    Effect.gen(function* () {
      const alice = yield* EventJournal.makeMemory
      const bob = yield* EventJournal.makeMemory
      const aliceDb = resolveReplicaAddress("projection", {
        serverUrl: "http://test",
        userId: "alice",
      }).database
      const bobDb = resolveReplicaAddress("projection", {
        serverUrl: "http://test",
        userId: "bob",
      }).database
      expect(aliceDb).not.toBe(bobDb)
      yield* Effect.scoped(
        Effect.gen(function* () {
          const aliceProjection = yield* makeProjection(
            BookmarkProjectionDomain,
            {
              database: yield* bookmarkOwner(aliceDb),
              journalDatabase: uniqueDatabase("alice-journal"),
              storeId: EventLogMessage.StoreId.make("bookmarks:alice"),
              journal: () => Layer.succeed(EventJournal.EventJournal, alice),
            },
          )
          const bobProjection = yield* makeProjection(
            BookmarkProjectionDomain,
            {
              database: yield* bookmarkOwner(bobDb),
              journalDatabase: uniqueDatabase("bob-journal"),
              storeId: EventLogMessage.StoreId.make("bookmarks:bob"),
              journal: () => Layer.succeed(EventJournal.EventJournal, bob),
            },
          )
          yield* writeBookmark(alice, [bookmark("fox", 1)])
          yield* aliceProjection.reconcile
          yield* bobProjection.reconcile
          expect(yield* aliceProjection.read).toHaveLength(1)
          expect(yield* bobProjection.read).toEqual([])
        }),
      )
    }),
  )

  it.live("serves offline reads from the durable projection", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("offline")
      const journalDatabase = uniqueDatabase("offline-journal")
      yield* writeBookmark(journal, [bookmark("fox", 1)])
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* bookmarkProjection(
            journal,
            database,
            journalDatabase,
          )
          // Reopening offline still materializes from the retained journal.
          expect(yield* projection.read).toMatchObject([bookmark("fox", 1)])
          yield* projection.reconcile
          expect(yield* projection.read).toMatchObject([bookmark("fox", 1)])
        }),
      )
    }),
  )

  it.live("a journal read failure is an observable failure, not empty", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("read-failure")
      const failing = EventJournal.EventJournal.of({
        ...journal,
        entries: Effect.fail(
          new EventJournal.EventJournalError({
            method: "entries",
            cause: new Error("journal read failed"),
          }),
        ),
      })
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* makeProjection(BookmarkProjectionDomain, {
            database: yield* bookmarkOwner(database),
            journalDatabase: uniqueDatabase("read-failure-journal"),
            storeId,
            journal: () => Layer.succeed(EventJournal.EventJournal, failing),
          })
          yield* projection.reconcile
          const status = yield* projection.status
          expect(status._tag).toBe("failed")
          const result = yield* Effect.exit(projection.read)
          expect(Exit.isFailure(result)).toBe(true)
        }),
      )
    }),
  )

  it.live("a poison entry halts the batch without skipping or clearing", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("poison")
      yield* journal.writeMany({
        entries: [
          {
            event: BookmarkRow.tag,
            primaryKey: "fox",
            payload: bookmarkPayload(bookmark("fox", 1)),
          },
          {
            event: BookmarkRow.tag,
            primaryKey: "bad",
            payload: new Uint8Array([0xff]),
          },
        ],
        effect: () => Effect.void,
      })
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* bookmarkProjection(
            journal,
            database,
            uniqueDatabase("poison-journal"),
          )
          yield* projection.reconcile
          const status = yield* projection.status
          expect(status._tag).toBe("failed")
          if (status._tag === "failed")
            expect(status.error.operation).toBe("apply")
          // The decodable earlier entry is not applied because the batch halts.
          const inspected = yield* inspectBookmarks(database)
          expect(inspected.rows).toEqual([])
          expect(inspected.progress).toEqual([])
        }),
      )
    }),
  )

  it.live("a background defect is observable and retries next wakeup", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("loop-defect")
      const journalDatabase = uniqueDatabase("loop-defect-journal")
      const test = makeTestDomain({ dieOnPrepare: { remaining: 1 } })
      yield* Effect.scoped(
        Effect.gen(function* () {
          const projection = yield* makeProjection(test.domain, {
            database: yield* makeProjectionDatabase({
              database,
              schema: test.schema,
              indexedDb: fakeIndexedDb,
            }),
            journalDatabase,
            storeId,
            journal: () => Layer.succeed(EventJournal.EventJournal, journal),
          })
          yield* projection.started
          yield* test.write(journal, ["a"])
          const post = yield* makeJournalHintPoster(journalDatabase)
          yield* post
          const failed = yield* eventually(
            Effect.flatMap(projection.status, (status) =>
              status._tag === "failed"
                ? Effect.succeed(status)
                : Effect.fail("not failed yet"),
            ),
          )
          // The defect is caught at the background boundary, not swallowed
          // into a stale ready state.
          expect(failed.error.operation).toBe("loop")
          yield* post
          yield* eventually(
            Effect.flatMap(projection.status, (status) =>
              status._tag === "ready"
                ? Effect.succeed(status)
                : Effect.fail("not ready yet"),
            ),
          )
          const rows = yield* projection.read
          expect(rows.map((row) => row.id)).toEqual(["a"])
          expect((yield* projection.status)._tag).toBe("ready")
        }),
      )
    }),
  )

  it.live(
    "one lazy connection survives journal failures and closes with the scope",
    () =>
      Effect.gen(function* () {
        const base = yield* EventJournal.makeMemory
        const database = uniqueDatabase("leak")
        const journalDatabase = uniqueDatabase("leak-journal")
        const tracking = trackingIndexedDb()
        let journalOpen = false
        let reads = 0
        const journal = EventJournal.EventJournal.of({
          ...base,
          entries: Effect.suspend(() => {
            reads += 1
            return base.entries
          }),
        })
        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const projection = yield* makeProjection(BookmarkProjectionDomain, {
          database: yield* makeProjectionDatabase({
            database,
            schema: AccountProjectionSchema,
            indexedDb: tracking.layer,
          }).pipe(Effect.provideService(Scope.Scope, scope)),
          journalDatabase,
          storeId,
          journal: () =>
            journalOpen
              ? Layer.succeed(EventJournal.EventJournal, journal)
              : Layer.effect(
                  EventJournal.EventJournal,
                  Effect.fail(
                    new EventJournal.EventJournalError({
                      method: "open",
                      cause: new Error("journal unavailable"),
                    }),
                  ),
                ),
        }).pipe(Effect.provideService(Scope.Scope, scope))

        yield* projection.reconcile
        expect((yield* projection.status)._tag).toBe("failed")
        // The shared owner opened once and is retained across journal failures.
        expect(tracking.opens).toHaveLength(1)
        expect(tracking.closes).toHaveLength(0)

        yield* projection.reconcile
        expect(tracking.opens).toHaveLength(1)
        expect(tracking.closes).toHaveLength(0)

        journalOpen = true
        yield* projection.reconcile
        expect((yield* projection.status)._tag).toBe("ready")
        expect(tracking.closes).toHaveLength(0)
        expect(yield* projection.read).toEqual([])

        const readsBefore = reads
        yield* Scope.close(scope, Exit.void)
        expect(tracking.closes).toHaveLength(1)
        const post = yield* makeJournalHintPoster(journalDatabase)
        yield* post
        yield* Effect.sleep("50 millis")
        // Scope disposal stopped the hint listener and coalescing loop.
        expect(reads).toBe(readsBefore)
      }),
  )
})

// ---------------------------------------------------------------------------
// Experimental replica composition through the ordinary mutation/query APIs.
// ---------------------------------------------------------------------------

const remoteNever = () =>
  Layer.effect(EventLogRemote.EventLogRemote, Effect.never)

const memoryPlatform = (
  userId: string,
  journal: EventJournal.EventJournal["Service"],
  serverUrl = "http://test",
): ReplicaPlatform => ({
  resolveAddress: (database) =>
    resolveReplicaAddress(database, { serverUrl, userId }),
  journal: () => Layer.succeed(EventJournal.EventJournal, journal),
  remote: remoteNever,
  registerIdentity: () => Effect.void,
  withIdentityLock: (_account, effect) => effect,
  persistent: KeyValueStore.layerMemory,
  session: KeyValueStore.layerMemory,
  recoveryHints: Stream.empty,
})

const accountProjectionLayer = (
  serverUrl: string,
  userId: string,
  indexedDb: Layer.Layer<IndexedDb.IndexedDb> = fakeIndexedDb,
) =>
  Layer.effect(
    AccountProjection,
    makeAccountProjection({
      database: resolveReplicaAddress("projection", { serverUrl, userId })
        .database,
      indexedDb,
    }),
  )

const openExperimental = (
  userId: string,
  journal: EventJournal.EventJournal["Service"],
  options: BookmarkProjectionReplica.ExperimentalOptions = {},
) =>
  Effect.gen(function* () {
    const serverUrl = uniqueDatabase("server")
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      BookmarkProjectionReplica.layer(
        Layer.succeed(BrowserReplica.Owner, {
          userId,
          platform: memoryPlatform(userId, journal, serverUrl),
        }),
        {
          journal: () => Layer.succeed(EventJournal.EventJournal, journal),
          ...options,
        },
      ).pipe(Layer.provide(accountProjectionLayer(serverUrl, userId))),
      scope,
    )
    const service = Context.get(context, BrowserReplica.Service)
    const space = yield* service.space(
      BookmarksDescriptor.resource.make(userId),
    )
    return { scope, space, context, serverUrl }
  })

/** Durable marker double for the experimental layer reset gate. */
const resetGateDouble = (
  options: { readonly marker?: boolean; readonly gateDelayMs?: number } = {},
) =>
  Effect.gen(function* () {
    const marker = yield* Ref.make(options.marker ?? false)
    const read = Ref.get(marker)
    const gate: ProjectionResetGate = {
      request: Ref.set(marker, true),
      scheduled:
        options.gateDelayMs === undefined
          ? read
          : read.pipe(Effect.delay(`${options.gateDelayMs} millis`)),
    }
    return { gate, marker }
  })

describe("experimental bookmark replica", () => {
  it("infers the experimental query success type", () => {
    const platform: ReplicaPlatform = {
      resolveAddress: (database) =>
        resolveReplicaAddress(database, {
          serverUrl: "http://type",
          userId: "alice",
        }),
      journal: () => EventJournal.layerMemory,
      remote: remoteNever,
      registerIdentity: () => Effect.void,
      withIdentityLock: (_account, effect) => effect,
      persistent: KeyValueStore.layerMemory,
      session: KeyValueStore.layerMemory,
      recoveryHints: Stream.empty,
    }
    const graph = ReplicaAtom.make(
      BookmarkProjectionReplica.layer(
        Layer.succeed(BrowserReplica.Owner, { userId: "alice", platform }),
      ).pipe(Layer.provide(accountProjectionLayer("http://type", "alice"))),
    )
    const rows = graph.query(
      BookmarksDescriptor.resource.make("alice"),
      ReadBookmarks,
    )(undefined)
    type AtomValue<A> = A extends Atom.Atom<infer V> ? V : never
    type Succeeded<V> = V extends {
      readonly _tag: "Success"
      readonly value: infer A
    }
      ? A
      : never
    expectTypeOf<Succeeded<AtomValue<typeof rows>>>().toEqualTypeOf<
      ReadonlyMap<string, Bookmark>
    >()
  })

  it.live("does not open the projection journal before the first read", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      let opened = 0
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const serverUrl = uniqueDatabase("server")
      const context = yield* Layer.buildWithScope(
        BookmarkProjectionReplica.layer(
          Layer.succeed(BrowserReplica.Owner, {
            userId: "alice",
            platform: memoryPlatform("alice", journal, serverUrl),
          }),
          {
            journal: () => {
              opened += 1
              return Layer.succeed(EventJournal.EventJournal, journal)
            },
          },
        ).pipe(Layer.provide(accountProjectionLayer(serverUrl, "alice"))),
        scope,
      )
      // Building the replica must not start the projection or touch the
      // journal, so the primary replica's scheduled discard still runs alone.
      expect(opened).toBe(0)
      const space = yield* Context.get(context, BrowserReplica.Service).space(
        BookmarksDescriptor.resource.make("alice"),
      )
      expect(yield* space.query(ReadBookmarks, undefined)).toEqual(new Map())
      expect(opened).toBe(1)
    }),
  )

  it.live("does not leak the input-only bound owner", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const serverUrl = uniqueDatabase("server")
      const context = yield* Layer.buildWithScope(
        BookmarkProjectionReplica.layer(
          Layer.succeed(BrowserReplica.Owner, {
            userId: "alice",
            platform: memoryPlatform("alice", journal, serverUrl),
          }),
          {
            journal: () => Layer.succeed(EventJournal.EventJournal, journal),
          },
        ).pipe(Layer.provide(accountProjectionLayer(serverUrl, "alice"))),
        scope,
      )
      expect(
        Context.getOrUndefined(context, BrowserReplica.BoundOwner),
      ).toBeUndefined()
      expect(Context.getOrUndefined(context, AccountProjection)).toBeUndefined()
      // The implementation service is reachable by convention; a formal
      // query-only encapsulation is P04.
      expect(
        Context.getOrUndefined(context, MaterializedBookmarks),
      ).toBeDefined()
    }),
  )

  it.live("commits through the journal then reads the materialized row", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const { scope, space, serverUrl } = yield* openExperimental(
        "alice",
        journal,
      )
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      yield* space.mutate(
        WriteBookmark,
        BookmarkRow.set(bookmark("fox", 1)).payload,
      )
      // Read-your-write: the mutation awaited post-commit materialization.
      expect(yield* space.query(ReadBookmarks, undefined)).toMatchObject(
        new Map([["fox", bookmark("fox", 1)]]),
      )
      expect(yield* journal.entries).toHaveLength(1)
      const database = resolveReplicaAddress("projection", {
        serverUrl,
        userId: "alice",
      }).database
      const inspected = yield* inspectBookmarks(database)
      expect(inspected.rows).toHaveLength(1)
      expect(inspected.progress).toHaveLength(1)
    }),
  )

  it.live("surfaces a projection failure through ReplicaAtom", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const failingJournal = () =>
        Layer.effect(
          EventJournal.EventJournal,
          Effect.fail(
            new EventJournal.EventJournalError({
              method: "open",
              cause: new Error("projection journal unavailable"),
            }),
          ),
        )
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const graph = ReplicaAtom.make(
        BookmarkProjectionReplica.layer(
          Layer.succeed(BrowserReplica.Owner, {
            userId: "alice",
            platform: memoryPlatform("alice", journal),
          }),
          { journal: failingJournal },
        ).pipe(Layer.provide(accountProjectionLayer("http://test", "alice"))),
      )
      const registry = AtomRegistry.make()
      yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()))
      const rows = graph.query(
        BookmarksDescriptor.resource.make("alice"),
        ReadBookmarks,
      )(undefined)
      registry.mount(rows)
      const result = yield* eventually(
        Effect.sync(() => registry.get(rows)).pipe(
          Effect.flatMap((value) =>
            value._tag === "Failure"
              ? Effect.succeed(value)
              : Effect.fail("not failed yet"),
          ),
        ),
      )
      expect(result._tag).toBe("Failure")
    }),
  )

  it.live(
    "clears a failed atom on recovery with no new entry or mutation",
    () =>
      Effect.gen(function* () {
        const base = yield* EventJournal.makeMemory
        let failReads = true
        const projectionJournal = EventJournal.EventJournal.of({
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
        const serverUrl = uniqueDatabase("server")
        const platform = memoryPlatform("alice", base, serverUrl)
        const graph = ReplicaAtom.make(
          BookmarkProjectionReplica.layer(
            Layer.succeed(BrowserReplica.Owner, {
              userId: "alice",
              platform,
            }),
            {
              journal: () =>
                Layer.succeed(EventJournal.EventJournal, projectionJournal),
            },
          ).pipe(Layer.provide(accountProjectionLayer(serverUrl, "alice"))),
        )
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()))
        const rows = graph.query(
          BookmarksDescriptor.resource.make("alice"),
          ReadBookmarks,
        )(undefined)
        registry.mount(rows)
        yield* eventually(
          Effect.sync(() => registry.get(rows)).pipe(
            Effect.flatMap((value) =>
              value._tag === "Failure"
                ? Effect.succeed(value)
                : Effect.fail("not failed yet"),
            ),
          ),
        )
        // Retry without any new journal entry: a health wake must re-run the
        // existing mounted query from Failure to Success.
        failReads = false
        const journalDatabase = platform.resolveAddress(
          BookmarksDescriptor.resource.journalDatabase("alice"),
        ).database
        const post = yield* makeJournalHintPoster(journalDatabase)
        yield* post
        const recovered = yield* eventually(
          Effect.sync(() => registry.get(rows)).pipe(
            Effect.flatMap((value) =>
              value._tag === "Success"
                ? Effect.succeed(value)
                : Effect.fail("not recovered yet"),
            ),
          ),
        )
        expect(recovered.value).toEqual(new Map())
      }),
  )

  it.live(
    "a local mutation dies before the journal insert while a reset is pending",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const gate = yield* resetGateDouble()
        const { scope, space, context } = yield* openExperimental(
          "alice",
          journal,
          { resetGate: gate.gate },
        )
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        yield* space.mutate(
          WriteBookmark,
          BookmarkRow.set(bookmark("fox", 1)).payload,
        )
        expect(yield* journal.entries).toHaveLength(1)

        const projection = Context.get(context, MaterializedBookmarks)
        expect(yield* projection.reset).toEqual({
          _tag: "pending",
          phase: "requested",
        })
        expect(yield* journal.entries).toHaveLength(1)

        // The gate runs inside the journal lock before writeMany inserts, so
        // the pre-commit rejection leaves the journal unchanged.
        const mutation = yield* Effect.exit(
          space.mutate(
            WriteBookmark,
            BookmarkRow.set(bookmark("bear", 2)).payload,
          ),
        )
        expect(Exit.isFailure(mutation)).toBe(true)
        if (Exit.isFailure(mutation)) {
          const defect = Cause.findDefect(mutation.cause)
          expect(defect._tag).toBe("Success")
          if (defect._tag === "Success")
            expect(defect.success).toBeInstanceOf(ProjectionResetPending)
        }
        expect(yield* journal.entries).toHaveLength(1)
        expect(
          (yield* journal.entries).some((entry) => entry.primaryKey === "bear"),
        ).toBe(false)

        // Reads fail closed while the fence is pending.
        const read = yield* Effect.exit(space.query(ReadBookmarks, undefined))
        expect(Exit.isFailure(read)).toBe(true)

        // Consumer deleted the journal and removed the marker last.
        yield* journal.destroy
        yield* Ref.set(gate.marker, false)
        yield* projection.reconcile
        expect((yield* projection.status)._tag).toBe("ready")
        expect(yield* space.query(ReadBookmarks, undefined)).toEqual(new Map())

        yield* space.mutate(
          WriteBookmark,
          BookmarkRow.set(bookmark("bear", 2)).payload,
        )
        expect(yield* space.query(ReadBookmarks, undefined)).toEqual(
          new Map([["bear", bookmark("bear", 2)]]),
        )
      }),
  )

  it.live("the pre-commit gate connection closes with the replica scope", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const tracking = trackingIndexedDb()
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const serverUrl = uniqueDatabase("gate-scope")
      const context = yield* Layer.buildWithScope(
        BookmarkProjectionReplica.layer(
          Layer.succeed(BrowserReplica.Owner, {
            userId: "alice",
            platform: memoryPlatform("alice", journal, serverUrl),
          }),
          {
            journal: () => Layer.succeed(EventJournal.EventJournal, journal),
          },
        ).pipe(
          Layer.provide(
            accountProjectionLayer(serverUrl, "alice", tracking.layer),
          ),
        ),
        scope,
      )
      const space = yield* Context.get(context, BrowserReplica.Service).space(
        BookmarksDescriptor.resource.make("alice"),
      )
      yield* space.mutate(
        WriteBookmark,
        BookmarkRow.set(bookmark("fox", 1)).payload,
      )
      // One owner connection shared by the projection and the write gate.
      expect(tracking.opens).toHaveLength(1)
      expect(tracking.closes).toHaveLength(0)
      yield* Scope.close(scope, Exit.void)
      expect(tracking.closes).toHaveLength(1)
    }),
  )

  it.live("the gate check does not deadlock with a concurrent reconcile", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const gate = yield* resetGateDouble({ gateDelayMs: 200 })
      const { scope, space, context } = yield* openExperimental(
        "alice",
        journal,
        { resetGate: gate.gate },
      )
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const projection = Context.get(context, MaterializedBookmarks)
      yield* space.mutate(
        WriteBookmark,
        BookmarkRow.set(bookmark("fox", 1)).payload,
      )
      // The mutate holds the journal lock while its gate reads the marker;
      // the reconcile concurrently holds the projection semaphore and waits
      // for the journal lock. A gate that took the semaphore would deadlock.
      const mutate = yield* space
        .mutate(WriteBookmark, BookmarkRow.set(bookmark("bear", 2)).payload)
        .pipe(Effect.forkChild)
      yield* Effect.all([Fiber.join(mutate), projection.reconcile], {
        concurrency: "unbounded",
      }).pipe(Effect.timeout("5 seconds"))
      expect(yield* journal.entries).toHaveLength(2)
      expect(yield* projection.read).toHaveLength(2)
    }),
  )
})
