import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbVersion,
  type IndexedDbQueryBuilder,
} from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import {
  EventJournal,
  EventLog,
  EventLogMessage,
  EventLogRemote,
} from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  BookmarkProjectionDomain,
  BookmarkProjectionSchema,
  BookmarkProjectionTable,
  BookmarkProjectionVersion,
  LegacyProgressTable,
} from "../src/bookmarks/BookmarkProjection.ts"
import {
  BookmarkCompaction,
  BookmarkRow,
  ReadBookmarks,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BookmarksReplica from "../src/bookmarks/BookmarksReplica.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import {
  bindingToken,
  ProjectionMetaTable,
  ProgressTable,
  ProjectionError,
  digestRows,
  makeProjection,
} from "../src/replication/Projection.ts"
import {
  resolveReplicaAddress,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let counter = 0
const uniqueDatabase = (label: string) =>
  `p03a-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

const storeId = EventLogMessage.StoreId.make("bookmarks:alice")

const bookmark = (characterId: string, msecs = 0): Bookmark => ({
  characterId,
  createdAt: new Date(msecs),
})

const encode = (payload: Schema.Schema.Type<typeof BookmarkRow.payload>) =>
  Schema.encodeSync(SchemaBinary.toCodec(BookmarkRow.payload))(payload)

const remoteEntry = (
  msecs: number,
  sequence: number,
  write: {
    readonly event: string
    readonly payload: Schema.Schema.Type<typeof BookmarkRow.payload>
  },
) =>
  new EventJournal.RemoteEntry({
    remoteSequence: sequence,
    entry: new EventJournal.Entry({
      id: EventJournal.makeEntryIdUnsafe({ msecs }),
      event: write.event,
      primaryKey: BookmarkRow.primaryKey(write.payload),
      payload: encode(write.payload),
    }),
  })

const importEntries = (
  journal: EventJournal.EventJournal["Service"],
  remoteId: EventJournal.RemoteId,
  entries: ReadonlyArray<EventJournal.RemoteEntry>,
) =>
  journal.writeFromRemote({
    remoteId,
    entries,
    effect: () => Effect.void,
  })

const projection = (
  journal: EventJournal.EventJournal["Service"],
  database: string,
  journalDatabase: string,
  domain: typeof BookmarkProjectionDomain = BookmarkProjectionDomain,
) =>
  makeProjection(domain, {
    database,
    journalDatabase,
    storeId,
    indexedDb: fakeIndexedDb,
    journal: () => Layer.succeed(EventJournal.EventJournal, journal),
  })

const withSchema = <A, E>(
  database: string,
  f: (
    qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<
      typeof BookmarkProjectionVersion
    >,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const qb = yield* BookmarkProjectionSchema.getQueryBuilder
    return yield* f(qb)
  }).pipe(
    Effect.provide(
      BookmarkProjectionSchema.layer(database).pipe(
        Layer.provide(fakeIndexedDb),
      ),
    ),
    Effect.catchTag("IndexedDbDatabaseError", (error) => Effect.die(error)),
  )

const inspect = (database: string) =>
  withSchema(database, (qb) =>
    Effect.gen(function* () {
      return {
        rows: yield* qb.from(BookmarkProjectionTable.tableName).select(),
        ledger: yield* qb
          .from(ProgressTable.tableName)
          .select("byNamespace")
          .equals(storeId),
        meta: yield* qb
          .from(ProjectionMetaTable.tableName)
          .select()
          .equals(storeId),
      }
    }),
  ).pipe(Effect.orDie)

const inspectRowsMeta = (database: string) =>
  withSchema(database, (qb) =>
    Effect.gen(function* () {
      return {
        rows: yield* qb.from(BookmarkProjectionTable.tableName).select(),
        meta: yield* qb
          .from(ProjectionMetaTable.tableName)
          .select()
          .equals(storeId),
      }
    }),
  ).pipe(Effect.orDie)

const inspectRowsLedger = (database: string) =>
  withSchema(database, (qb) =>
    Effect.gen(function* () {
      return {
        rows: yield* qb.from(BookmarkProjectionTable.tableName).select(),
        ledger: yield* qb
          .from(ProgressTable.tableName)
          .select("byNamespace")
          .equals(storeId),
      }
    }),
  ).pipe(Effect.orDie)

const inspectLedgerMeta = (database: string) =>
  withSchema(database, (qb) =>
    Effect.gen(function* () {
      return {
        ledger: yield* qb
          .from(ProgressTable.tableName)
          .select("byNamespace")
          .equals(storeId),
        meta: yield* qb
          .from(ProjectionMetaTable.tableName)
          .select()
          .equals(storeId),
      }
    }),
  ).pipe(Effect.orDie)

const rawCount = (database: string, table: string) =>
  withSchema<number, Error>(database, (qb) =>
    Effect.callback<number, Error>((resume) => {
      const request = qb.database.current
        .transaction([table], "readonly")
        .objectStore(table)
        .count()
      request.onsuccess = () => resume(Effect.succeed(request.result))
      request.onerror = () =>
        resume(Effect.fail(request.error ?? new Error("raw count failed")))
    }),
  )

const deleteRow = (database: string, characterId: string) =>
  withSchema(database, (qb) =>
    qb.from(BookmarkProjectionTable.tableName).delete().equals(characterId),
  )

const deleteLedger = (database: string) =>
  withSchema(database, (qb) =>
    qb.from(ProgressTable.tableName).delete("byNamespace").equals(storeId),
  )

const deleteMeta = (database: string) =>
  withSchema(database, (qb) =>
    qb.from(ProjectionMetaTable.tableName).delete().equals(storeId),
  )

const rawPut = (
  database: string,
  table: string,
  value: Record<string, unknown>,
) =>
  withSchema<string, Error>(database, (qb) =>
    Effect.callback<string, Error>((resume) => {
      const tx = qb.database.current.transaction([table], "readwrite")
      tx.objectStore(table).put(value)
      tx.oncomplete = () => resume(Effect.succeed(table))
      tx.onerror = () =>
        resume(Effect.fail(tx.error ?? new Error("raw put failed")))
    }),
  )

/**
 * Independent cold oracle: the production memory `BookmarksReplica` and its
 * `BookmarkHandlers` replay a fresh journal seeded with the same entries. It
 * does not use `BookmarkProjectionDomain.prepare`, so the persistent path and
 * the oracle cannot share the operation-resolution code under test.
 */
const oracleRows = (entries: ReadonlyArray<EventJournal.Entry>) =>
  Effect.gen(function* () {
    const journal = yield* EventJournal.makeMemory
    yield* journal.writeFromRemote({
      remoteId: EventJournal.makeRemoteIdUnsafe(),
      entries: entries.map(
        (entry, index) =>
          new EventJournal.RemoteEntry({
            entry,
            remoteSequence: index + 1,
          }),
      ),
      effect: () => Effect.void,
    })
    const serverUrl = "http://oracle"
    const userId = "oracle"
    const platform: ReplicaPlatform = {
      resolveAddress: (database) =>
        resolveReplicaAddress(database, { serverUrl, userId }),
      journal: () => Layer.succeed(EventJournal.EventJournal, journal),
      remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
      registerIdentity: () => Effect.void,
      withIdentityLock: (_account, effect) => effect,
      persistent: KeyValueStore.layerMemory,
      session: KeyValueStore.layerMemory,
      recoveryHints: Stream.empty,
    }
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      BookmarksReplica.layer(
        Layer.succeed(BrowserReplica.Owner, { platform, userId }),
      ),
      scope,
    )
    const space = yield* Context.get(context, BrowserReplica.Service).space(
      BookmarksDescriptor.resource.make(userId),
    )
    const rows = yield* space.query(ReadBookmarks, undefined)
    yield* Scope.close(scope, Exit.void)
    return [...rows.values()].sort((a, b) =>
      a.characterId.localeCompare(b.characterId),
    )
  })

const compactWithNative = (entries: ReadonlyArray<EventJournal.Entry>) =>
  Effect.gen(function* () {
    const registryContext = yield* Effect.scoped(
      Layer.build(EventLog.layerRegistry),
    )
    const registry = Context.get(registryContext, EventLog.Registry)
    yield* Effect.scoped(
      Layer.build(
        BookmarkCompaction.pipe(
          Layer.provide(Layer.succeed(EventLog.Registry, registry)),
        ),
      ),
    )
    const compactor = registry.compactors.get(BookmarkRow.tag)
    if (compactor === undefined)
      return yield* Effect.die("no bookmark compactor")
    const kept: Array<EventJournal.Entry> = []
    yield* compactor.effect({
      entries,
      write: (entry) => Effect.sync(() => kept.push(entry)),
    })
    return kept
  })

const readSorted = (
  service: Effect.Success<ReturnType<typeof projection>>,
): Effect.Effect<ReadonlyArray<Bookmark>> =>
  Effect.map(service.read, (rows) =>
    [...rows].sort((a, b) => a.characterId.localeCompare(b.characterId)),
  )

const mutableJournal = (base: EventJournal.EventJournal["Service"]) => {
  let current: ReadonlyArray<EventJournal.Entry> = []
  const service = EventJournal.EventJournal.of({
    ...base,
    entries: Effect.sync(() => current),
  })
  return {
    service,
    set: (entries: ReadonlyArray<EventJournal.Entry>) => {
      current = entries
    },
    sync: Effect.map(base.entries, (entries) => {
      current = entries
      return entries
    }),
  }
}

const draftDomain = (
  options: {
    readonly failIntegrityOnce?: { remaining: number }
    readonly failWriteOnce?: { remaining: number }
    readonly onPrepare?: () => void
  } = {},
): typeof BookmarkProjectionDomain => ({
  ...BookmarkProjectionDomain,
  prepare: (input) =>
    BookmarkProjectionDomain.prepare(input).pipe(
      Effect.tap(() =>
        Effect.sync(() => {
          options.onPrepare?.()
        }),
      ),
    ),
  write: (input) =>
    BookmarkProjectionDomain.write(input).pipe(
      Effect.andThen(
        Effect.suspend(() => {
          const fault = options.failWriteOnce
          if (fault === undefined || fault.remaining <= 0) return Effect.void
          fault.remaining -= 1
          return Effect.fail(
            new ProjectionError({
              operation: "apply",
              cause: new Error("write failed after row writes"),
            }),
          )
        }),
      ),
    ),
  integrity: (qb) =>
    BookmarkProjectionDomain.integrity(qb).pipe(
      Effect.flatMap((value) =>
        Effect.suspend(() => {
          const fault = options.failIntegrityOnce
          if (fault === undefined || fault.remaining <= 0)
            return Effect.succeed(value)
          fault.remaining -= 1
          return Effect.fail(
            new ProjectionError({
              operation: "integrity",
              cause: new Error("integrity failed after row writes"),
            }),
          )
        }),
      ),
    ),
})

describe("durable projection protocol (fake IndexedDB)", () => {
  it.live("counts the first scan, a no-op scan, and one new handler", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("counts")
      const journalDatabase = uniqueDatabase("counts-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      let prepared = 0
      const domain = draftDomain({
        onPrepare: () => {
          prepared += 1
        },
      })
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(
            journal,
            database,
            journalDatabase,
            domain,
          )
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
            remoteEntry(2_000, 2, BookmarkRow.set(bookmark("bear", 2))),
          ])
          yield* service.reconcile
          expect(prepared).toBe(2)
          expect(yield* service.status).toMatchObject({
            _tag: "ready",
            journalEntries: 2,
            appliedEntries: 2,
            journalScans: 2,
          })
          yield* service.reconcile
          expect(prepared).toBe(2)
          expect(yield* service.status).toMatchObject({
            _tag: "ready",
            journalEntries: 2,
            appliedEntries: 2,
            journalScans: 3,
          })
          yield* importEntries(journal, remoteId, [
            remoteEntry(3_000, 3, BookmarkRow.set(bookmark("wolf", 3))),
          ])
          yield* service.reconcile
          expect(prepared).toBe(3)
          expect(yield* service.status).toMatchObject({
            _tag: "ready",
            journalEntries: 3,
            appliedEntries: 3,
            journalScans: 4,
          })
        }),
      )
    }),
  )

  it.live(
    "matches a cold oracle after late older events and every row case",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = uniqueDatabase("oracle")
        const journalDatabase = uniqueDatabase("oracle-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const steps: ReadonlyArray<ReadonlyArray<EventJournal.RemoteEntry>> = [
          [remoteEntry(2_000, 1, BookmarkRow.set(bookmark("fox", 2)))],
          [
            remoteEntry(
              3_000,
              2,
              BookmarkRow.patch("fox", { createdAt: new Date(3) }),
            ),
          ],
          // Older set arrives late; the newer patch must win.
          [remoteEntry(1_000, 3, BookmarkRow.set(bookmark("fox", 1)))],
          // Missing-row patch and remove are no-ops.
          [
            remoteEntry(
              4_000,
              4,
              BookmarkRow.patch("ghost", { createdAt: new Date(4) }),
            ),
            remoteEntry(5_000, 5, BookmarkRow.remove("ghost")),
          ],
          // A full set replaces, then a newer-only patch applies on top.
          [
            remoteEntry(6_000, 6, BookmarkRow.set(bookmark("fox", 6))),
            remoteEntry(
              7_000,
              7,
              BookmarkRow.patch("fox", { createdAt: new Date(7) }),
            ),
          ],
          [remoteEntry(8_000, 8, BookmarkRow.set(bookmark("bear", 8)))],
          [remoteEntry(9_000, 9, BookmarkRow.remove("bear"))],
          [remoteEntry(10_000, 10, BookmarkRow.remove("bear"))],
        ]
        yield* Effect.scoped(
          Effect.gen(function* () {
            let sequence = 0
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            yield* service.started
            for (const step of steps) {
              yield* importEntries(
                journal,
                remoteId,
                step.map(
                  (entry) =>
                    new EventJournal.RemoteEntry({
                      entry: entry.entry,
                      remoteSequence: ++sequence,
                    }),
                ),
              )
              yield* service.reconcile
              const journalEntries = yield* journal.entries
              const expected = yield* oracleRows(journalEntries)
              expect(yield* readSorted(service)).toEqual(expected)
            }
            expect(yield* readSorted(service)).toEqual([bookmark("fox", 7)])
          }),
        )
      }),
  )

  it.live(
    "native journal dedups a same-id import and ignores a changed payload",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const id = EventJournal.makeEntryIdUnsafe({ msecs: 1_000 })
        const entry = (msecs: number) =>
          new EventJournal.RemoteEntry({
            remoteSequence: 1,
            entry: new EventJournal.Entry({
              id,
              event: BookmarkRow.tag,
              primaryKey: "fox",
              payload: encode(
                BookmarkRow.set({
                  characterId: "fox",
                  createdAt: new Date(msecs),
                }).payload,
              ),
            }),
          })
        yield* importEntries(journal, remoteId, [entry(1)])
        const duplicate = yield* importEntries(journal, remoteId, [entry(2)])
        expect(duplicate.duplicateEntries).toHaveLength(1)
        const stored = yield* journal.entries
        expect(stored).toHaveLength(1)
        // The ID ledger intentionally relies on this immutable-entry contract;
        // a direct IndexedDB rewrite under the same id is out of scope.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              uniqueDatabase("same-id-payload"),
              uniqueDatabase("same-id-payload-journal"),
            )
            expect(yield* readSorted(service)).toEqual([bookmark("fox", 1)])
          }),
        )
      }),
  )

  it.live("a duplicate entry id is idempotent and does not reapply", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("duplicate")
      const journalDatabase = uniqueDatabase("duplicate-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      const entry = remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1)))
      let prepared = 0
      const domain = draftDomain({
        onPrepare: () => {
          prepared += 1
        },
      })
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(
            journal,
            database,
            journalDatabase,
            domain,
          )
          yield* service.started
          yield* importEntries(journal, remoteId, [entry])
          yield* service.reconcile
          expect(prepared).toBe(1)
          const duplicate = yield* importEntries(journal, remoteId, [entry])
          expect(duplicate.duplicateEntries).toHaveLength(1)
          yield* service.reconcile
          expect(prepared).toBe(1)
          expect(yield* readSorted(service)).toEqual([bookmark("fox", 1)])
          const inspected = yield* inspect(database)
          expect(inspected.ledger).toHaveLength(1)
        }),
      )
    }),
  )

  it.live(
    "aborts a stale P snapshot and retries with fresh progress and journal",
    () =>
      Effect.gen(function* () {
        const base = yield* EventJournal.makeMemory
        const database = uniqueDatabase("cas")
        const journalDatabase = uniqueDatabase("cas-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        let inject = false
        let prepared = 0
        const added = remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1)))
        const view = mutableJournal(base)
        const journal = EventJournal.EventJournal.of({
          ...view.service,
          entries: Effect.suspend(() =>
            Effect.gen(function* () {
              if (inject) {
                inject = false
                yield* externalApply(
                  database,
                  bookmark("fox", 1),
                  added.entry.idString,
                ).pipe(Effect.orDie)
              }
              return yield* view.service.entries
            }),
          ),
        })
        const domain = draftDomain({
          onPrepare: () => {
            prepared += 1
          },
        })
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
              domain,
            )
            yield* service.started
            yield* importEntries(base, remoteId, [added])
            yield* view.sync
            inject = true
            yield* service.reconcile
            expect(prepared).toBe(1)
            expect(yield* service.status).toMatchObject({
              _tag: "ready",
              journalScans: 3,
            })
            expect(yield* readSorted(service)).toEqual([bookmark("fox", 1)])
            const inspected = yield* inspect(database)
            expect(inspected.ledger).toHaveLength(1)
          }),
        )
      }),
  )

  it.live("concurrent reconciles apply each entry once", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("concurrent")
      const journalDatabase = uniqueDatabase("concurrent-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      let prepared = 0
      const domain = draftDomain({
        onPrepare: () => {
          prepared += 1
        },
      })
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(
            journal,
            database,
            journalDatabase,
            domain,
          )
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          ])
          const first = yield* Effect.forkChild(service.reconcile)
          const second = yield* Effect.forkChild(service.reconcile)
          yield* Fiber.join(first)
          yield* Fiber.join(second)
          expect(prepared).toBe(1)
          expect(yield* readSorted(service)).toEqual([bookmark("fox", 1)])
          const inspected = yield* inspect(database)
          expect(inspected.ledger).toHaveLength(1)
        }),
      )
    }),
  )

  it.live(
    "rolls back rows, ledger, and meta when integrity fails after writes",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = uniqueDatabase("meta-rollback")
        const journalDatabase = uniqueDatabase("meta-rollback-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const fault = { remaining: 0 }
        const domain = draftDomain({ failIntegrityOnce: fault })
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
              domain,
            )
            yield* service.started
            const initial = yield* inspect(database)
            yield* importEntries(journal, remoteId, [
              remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
              remoteEntry(2_000, 2, BookmarkRow.set(bookmark("bear", 2))),
            ])
            fault.remaining = 1
            yield* service.reconcile
            expect((yield* service.status)._tag).toBe("failed")
            const failed = yield* inspect(database)
            expect(failed.rows).toEqual([])
            expect(failed.ledger).toEqual([])
            // The failed transaction rolled back; only initial empty meta remains.
            expect(failed.meta).toEqual(initial.meta)
            yield* service.reconcile
            expect((yield* service.status)._tag).toBe("ready")
            const recovered = yield* inspect(database)
            expect(recovered.rows.map((row) => row.characterId).sort()).toEqual(
              ["bear", "fox"],
            )
            expect(recovered.ledger).toHaveLength(2)
            expect(recovered.meta).toHaveLength(1)
          }),
        )
      }),
  )

  it.live(
    "recovers a journal commit that happened before projection state",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = uniqueDatabase("crash")
        const journalDatabase = uniqueDatabase("crash-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        // The journal commits while no projection service exists yet.
        yield* importEntries(journal, remoteId, [
          remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          remoteEntry(2_000, 2, BookmarkRow.set(bookmark("bear", 2))),
        ])
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            expect(yield* readSorted(service)).toEqual([
              bookmark("bear", 2),
              bookmark("fox", 1),
            ])
            expect(yield* service.status).toMatchObject({
              _tag: "ready",
              appliedEntries: 2,
            })
            const inspected = yield* inspect(database)
            expect(inspected.ledger).toHaveLength(2)
            expect(inspected.meta).toHaveLength(1)
          }),
        )
      }),
  )

  it.live(
    "detects deleted rows and rebuilds instead of serving false current",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = uniqueDatabase("row-loss")
        const journalDatabase = uniqueDatabase("row-loss-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            yield* service.started
            yield* importEntries(journal, remoteId, [
              remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
              remoteEntry(2_000, 2, BookmarkRow.set(bookmark("bear", 2))),
            ])
            yield* service.reconcile
            const before = yield* inspect(database)
            const generation = before.meta[0]?.generation
            yield* deleteRow(database, "fox")
            expect((yield* inspect(database)).rows).toHaveLength(1)
            yield* service.reconcile
            expect((yield* service.status)._tag).toBe("ready")
            expect(yield* readSorted(service)).toEqual([
              bookmark("bear", 2),
              bookmark("fox", 1),
            ])
            const after = yield* inspect(database)
            expect(after.ledger).toHaveLength(2)
            expect(after.meta[0]?.generation).not.toBe(generation)
          }),
        )
      }),
  )

  it.live("repopulates a deleted ledger without losing existing rows", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("ledger-loss")
      const journalDatabase = uniqueDatabase("ledger-loss-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(journal, database, journalDatabase)
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
            remoteEntry(2_000, 2, BookmarkRow.set(bookmark("bear", 2))),
          ])
          yield* service.reconcile
          const before = yield* inspect(database)
          const generation = before.meta[0]?.generation
          yield* deleteLedger(database)
          yield* service.reconcile
          expect(yield* readSorted(service)).toEqual([
            bookmark("bear", 2),
            bookmark("fox", 1),
          ])
          const after = yield* inspect(database)
          expect(after.ledger).toHaveLength(2)
          // Reapplying retained entries does not change the identity when the
          // rows and meta already agree.
          expect(after.meta[0]?.generation).toBe(generation)
        }),
      )
    }),
  )

  it.live("an unreadable ledger fails closed and preserves derived state", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("corrupt-ledger")
      const journalDatabase = uniqueDatabase("corrupt-ledger-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(journal, database, journalDatabase)
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          ])
          yield* service.reconcile
          const before = yield* inspectRowsMeta(database)
          yield* rawPut(database, ProgressTable.tableName, {
            namespace: storeId,
            entryId: "not-an-entry-id",
            appliedAt: 1,
          })
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("blocked")
          if (status._tag === "blocked")
            expect(status.reason._tag).toBe("authorityUnknown")
          expect(Exit.isFailure(yield* Effect.exit(service.read))).toBe(true)
          const after = yield* inspectRowsMeta(database)
          expect(after.rows).toEqual(before.rows)
          expect(after.meta).toEqual(before.meta)
          expect(yield* journal.entries).toHaveLength(1)
        }),
      )
    }),
  )

  it.live("corrupt meta with history loss blocks before any rebuild", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("corrupt-meta-loss")
      const journalDatabase = uniqueDatabase("corrupt-meta-loss-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      const view = mutableJournal(journal)
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(
            view.service,
            database,
            journalDatabase,
          )
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          ])
          yield* view.sync
          yield* service.reconcile
          const before = yield* inspectRowsLedger(database)
          yield* rawPut(database, ProjectionMetaTable.tableName, {
            namespace: storeId,
          })
          view.set([])
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("blocked")
          if (status._tag === "blocked")
            expect(status.reason._tag).toBe("authorityLoss")
          expect(Exit.isFailure(yield* Effect.exit(service.read))).toBe(true)
          const after = yield* inspectRowsLedger(database)
          expect(after.rows).toEqual(before.rows)
          expect(after.ledger).toEqual(before.ledger)
          // The malformed meta row is preserved, not silently replaced.
          expect(yield* rawCount(database, ProjectionMetaTable.tableName)).toBe(
            1,
          )
        }),
      )
    }),
  )

  it.live("corrupt rows with history loss block before any rebuild", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("corrupt-rows-loss")
      const journalDatabase = uniqueDatabase("corrupt-rows-loss-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      const view = mutableJournal(journal)
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(
            view.service,
            database,
            journalDatabase,
          )
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          ])
          yield* view.sync
          yield* service.reconcile
          const before = yield* inspectLedgerMeta(database)
          yield* rawPut(database, BookmarkProjectionTable.tableName, {
            characterId: "broken",
          })
          view.set([])
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("blocked")
          if (status._tag === "blocked")
            expect(status.reason._tag).toBe("authorityLoss")
          const after = yield* inspectLedgerMeta(database)
          expect(after.ledger).toEqual(before.ledger)
          expect(after.meta).toEqual(before.meta)
          expect(
            yield* rawCount(database, BookmarkProjectionTable.tableName),
          ).toBe(2)
        }),
      )
    }),
  )

  it.live("corrupt meta without history loss fails closed on identity", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("corrupt-meta")
      const journalDatabase = uniqueDatabase("corrupt-meta-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(journal, database, journalDatabase)
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          ])
          yield* service.reconcile
          const before = yield* inspectRowsLedger(database)
          yield* rawPut(database, ProjectionMetaTable.tableName, {
            namespace: storeId,
          })
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("blocked")
          if (status._tag === "blocked")
            expect(status.reason._tag).toBe("identityUnreadable")
          const after = yield* inspectRowsLedger(database)
          expect(after.rows).toEqual(before.rows)
          expect(after.ledger).toEqual(before.ledger)
        }),
      )
    }),
  )

  it.live(
    "corrupt rows without history loss rebuild from the validated ledger",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = uniqueDatabase("corrupt-rows")
        const journalDatabase = uniqueDatabase("corrupt-rows-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            yield* service.started
            yield* importEntries(journal, remoteId, [
              remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
            ])
            yield* service.reconcile
            const before = yield* inspectLedgerMeta(database)
            const generation = before.meta[0]?.generation
            yield* rawPut(database, BookmarkProjectionTable.tableName, {
              characterId: "broken",
            })
            yield* service.reconcile
            expect((yield* service.status)._tag).toBe("ready")
            expect(yield* readSorted(service)).toEqual([bookmark("fox", 1)])
            const after = yield* inspect(database)
            expect(after.rows).toHaveLength(1)
            expect(after.ledger).toHaveLength(1)
            expect(after.meta[0]?.generation).not.toBe(generation)
            expect(
              yield* rawCount(database, BookmarkProjectionTable.tableName),
            ).toBe(1)
          }),
        )
      }),
  )

  it.live(
    "a successful empty journal is ready but never hides an unavailable one",
    () =>
      Effect.gen(function* () {
        const empty = yield* EventJournal.makeMemory
        const database = uniqueDatabase("empty")
        const journalDatabase = uniqueDatabase("empty-journal")
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(empty, database, journalDatabase)
            expect(yield* service.read).toEqual([])
            expect(yield* service.status).toMatchObject({
              _tag: "ready",
              journalEntries: 0,
            })
          }),
        )

        const failingDb = uniqueDatabase("unavailable")
        const failingJournalDb = uniqueDatabase("unavailable-journal")
        const failing = EventJournal.EventJournal.of({
          ...empty,
          entries: Effect.fail(
            new EventJournal.EventJournalError({
              method: "entries",
              cause: new Error("journal unavailable"),
            }),
          ),
        })
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              failing,
              failingDb,
              failingJournalDb,
            )
            yield* service.reconcile
            const status = yield* service.status
            expect(status._tag).toBe("failed")
            if (status._tag === "failed")
              expect(status.error.operation).toBe("journal")
            expect(Exit.isFailure(yield* Effect.exit(service.read))).toBe(true)
            const inspected = yield* inspect(failingDb)
            expect(inspected.meta).toEqual([])
            expect(inspected.ledger).toEqual([])
          }),
        )
      }),
  )

  it.live("an empty journal plus a non-empty ledger is authority loss", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("authority-loss")
      const journalDatabase = uniqueDatabase("authority-loss-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const view = mutableJournal(journal)
          const service = yield* projection(
            view.service,
            database,
            journalDatabase,
          )
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          ])
          yield* view.sync
          yield* service.reconcile
          const before = yield* inspect(database)
          // The journal is replaced by an empty, successfully read history.
          view.set([])
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("blocked")
          if (status._tag === "blocked") {
            expect(status.reason._tag).toBe("authorityLoss")
            if (status.reason._tag === "authorityLoss")
              expect(status.reason.missing).toHaveLength(1)
          }
          expect(Exit.isFailure(yield* Effect.exit(service.read))).toBe(true)
          const after = yield* inspect(database)
          expect(after.rows).toEqual(before.rows)
          expect(after.ledger).toEqual(before.ledger)
          expect(after.meta).toEqual(before.meta)
        }),
      )
    }),
  )

  it.live("blocks authority loss even when the meta row is missing", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("missing-meta-loss")
      const journalDatabase = uniqueDatabase("missing-meta-loss-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const view = mutableJournal(journal)
          const service = yield* projection(
            view.service,
            database,
            journalDatabase,
          )
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          ])
          yield* view.sync
          yield* service.reconcile
          const before = yield* inspect(database)
          yield* deleteMeta(database)
          view.set([])
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("blocked")
          if (status._tag === "blocked")
            expect(status.reason._tag).toBe("authorityLoss")
          const after = yield* inspect(database)
          expect(after.rows).toEqual(before.rows)
          expect(after.ledger).toEqual(before.ledger)
        }),
      )
    }),
  )

  it.live("rebuilds when the persisted derived schema version changes", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("schema-version")
      const journalDatabase = uniqueDatabase("schema-version-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(journal, database, journalDatabase)
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          ])
          yield* service.reconcile
          const before = yield* inspect(database)
          const meta = before.meta[0]!
          yield* withSchema(database, (qb) =>
            qb.from(ProjectionMetaTable.tableName).upsert({
              ...meta,
              schemaVersion: meta.schemaVersion + 1,
            }),
          )
          yield* service.reconcile
          expect((yield* service.status)._tag).toBe("ready")
          expect(yield* readSorted(service)).toEqual([bookmark("fox", 1)])
          const after = yield* inspect(database)
          expect(after.meta[0]?.schemaVersion).toBe(2)
          expect(after.meta[0]?.generation).not.toBe(meta.generation)
        }),
      )
    }),
  )

  it.live(
    "incoming native compaction leaves the local journal append-only",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const entries = [
          remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          remoteEntry(2_000, 2, BookmarkRow.set(bookmark("fox", 2))),
          remoteEntry(
            3_000,
            3,
            BookmarkRow.patch("fox", { createdAt: new Date(3) }),
          ),
          remoteEntry(4_000, 4, BookmarkRow.set(bookmark("bear", 4))),
        ]
        yield* journal.writeFromRemote({
          remoteId,
          entries,
          compact: (incoming) =>
            compactWithNative(incoming.map((item) => item.entry)),
          effect: () => Effect.void,
        })
        // The native journal commits the originals; compaction only shapes the
        // incoming handler batch and cold views.
        const stored = yield* journal.entries
        expect(stored).toHaveLength(entries.length)
        const cold = yield* oracleRows(stored)
        expect(cold).toEqual(
          yield* oracleRows(entries.map((item) => item.entry)),
        )
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              uniqueDatabase("incoming-compaction"),
              uniqueDatabase("incoming-compaction-journal"),
            )
            expect(yield* readSorted(service)).toEqual(cold)
            expect((yield* service.status)._tag).toBe("ready")
          }),
        )
      }),
  )

  it.live(
    "fresh retained drop-only compaction matches the memory cold oracle",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const entries = [
          remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          remoteEntry(2_000, 2, BookmarkRow.set(bookmark("fox", 2))),
          remoteEntry(
            3_000,
            3,
            BookmarkRow.patch("fox", { createdAt: new Date(3) }),
          ),
          remoteEntry(4_000, 4, BookmarkRow.set(bookmark("bear", 4))),
        ]
        yield* importEntries(journal, remoteId, entries)
        const full = yield* journal.entries
        const kept = yield* compactWithNative(full)
        expect(kept.length).toBeLessThan(full.length)
        const cold = yield* oracleRows(full)
        expect(yield* oracleRows(kept)).toEqual(cold)

        const retainedJournal = yield* EventJournal.makeMemory
        yield* importEntries(
          retainedJournal,
          EventJournal.makeRemoteIdUnsafe(),
          kept.map(
            (entry, index) =>
              new EventJournal.RemoteEntry({
                entry,
                remoteSequence: index + 1,
              }),
          ),
        )
        yield* Effect.scoped(
          Effect.gen(function* () {
            const fresh = yield* projection(
              retainedJournal,
              uniqueDatabase("compacted-fresh"),
              uniqueDatabase("compacted-fresh-journal"),
            )
            expect(yield* readSorted(fresh)).toEqual(cold)
            expect((yield* fresh.status)._tag).toBe("ready")
          }),
        )
      }),
  )

  it.live(
    "simulated physical retained shrink blocks as unsupported history",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const entries = [
          remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
          remoteEntry(2_000, 2, BookmarkRow.set(bookmark("fox", 2))),
          remoteEntry(
            3_000,
            3,
            BookmarkRow.patch("fox", { createdAt: new Date(3) }),
          ),
          remoteEntry(4_000, 4, BookmarkRow.set(bookmark("bear", 4))),
        ]
        yield* importEntries(journal, remoteId, entries)
        const full = yield* journal.entries
        const kept = yield* compactWithNative(full)
        expect(kept.length).toBeLessThan(full.length)
        const database = uniqueDatabase("compacted-existing")
        const journalDatabase = uniqueDatabase("compacted-existing-journal")
        const view = mutableJournal(journal)
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              view.service,
              database,
              journalDatabase,
            )
            yield* service.started
            yield* view.sync
            yield* service.reconcile
            const before = yield* inspect(database)
            // Physical shrink of retained local history is not compaction.
            view.set(kept)
            yield* service.reconcile
            const status = yield* service.status
            expect(status._tag).toBe("blocked")
            if (status._tag === "blocked")
              expect(status.reason._tag).toBe("authorityLoss")
            expect(Exit.isFailure(yield* Effect.exit(service.read))).toBe(true)
            const after = yield* inspect(database)
            expect(after.rows).toEqual(before.rows)
            expect(after.ledger).toEqual(before.ledger)
            expect(after.meta).toEqual(before.meta)
          }),
        )
      }),
  )

  it.live("a patch-only physical history loss blocks without clearing", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      const entries = [
        remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
        remoteEntry(
          2_000,
          2,
          BookmarkRow.patch("fox", { createdAt: new Date(2) }),
        ),
      ]
      yield* importEntries(journal, remoteId, entries)
      const database = uniqueDatabase("patch-only-loss")
      const journalDatabase = uniqueDatabase("patch-only-loss-journal")
      const view = mutableJournal(journal)
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(
            view.service,
            database,
            journalDatabase,
          )
          yield* service.started
          yield* view.sync
          yield* service.reconcile
          const before = yield* inspect(database)
          // A newer patch retains a same-row event, but the set it patched is
          // gone; replaying the patch alone would silently empty the row.
          view.set([entries[1]!.entry])
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("blocked")
          if (status._tag === "blocked")
            expect(status.reason._tag).toBe("authorityLoss")
          const after = yield* inspect(database)
          expect(after.rows).toEqual(before.rows)
          expect(after.ledger).toEqual(before.ledger)
          expect(after.meta).toEqual(before.meta)
        }),
      )
    }),
  )

  it.live("a lost remove with a newer patch still blocks authority loss", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      const entries = [
        remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
        remoteEntry(2_000, 2, BookmarkRow.remove("fox")),
      ]
      yield* importEntries(journal, remoteId, entries)
      const database = uniqueDatabase("lost-remove")
      const journalDatabase = uniqueDatabase("lost-remove-journal")
      const view = mutableJournal(journal)
      const newerPatch = remoteEntry(
        3_000,
        3,
        BookmarkRow.patch("fox", { createdAt: new Date(3) }),
      )
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(
            view.service,
            database,
            journalDatabase,
          )
          yield* service.started
          yield* view.sync
          yield* service.reconcile
          expect(yield* readSorted(service)).toEqual([])
          const before = yield* inspect(database)
          view.set([newerPatch.entry])
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("blocked")
          if (status._tag === "blocked")
            expect(status.reason._tag).toBe("authorityLoss")
          const after = yield* inspect(database)
          expect(after.rows).toEqual(before.rows)
          expect(after.ledger).toEqual(before.ledger)
          expect(after.meta).toEqual(before.meta)
        }),
      )
    }),
  )

  it.live("keeps a poison entry observable without skipping or clearing", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("poison")
      const journalDatabase = uniqueDatabase("poison-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      const poison = new EventJournal.RemoteEntry({
        remoteSequence: 2,
        entry: new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 2_000 }),
          event: BookmarkRow.tag,
          primaryKey: "bad",
          payload: new Uint8Array([0xff]),
        }),
      })
      yield* importEntries(journal, remoteId, [
        remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
        poison,
      ])
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(journal, database, journalDatabase)
          yield* service.reconcile
          const status = yield* service.status
          expect(status._tag).toBe("failed")
          if (status._tag === "failed") {
            expect(status.error.operation).toBe("apply")
            expect(
              String((status.error.cause as { entryId?: string }).entryId),
            ).toBe(poison.entry.idString)
          }
          const inspected = yield* inspect(database)
          expect(inspected.rows).toEqual([])
          expect(inspected.ledger).toEqual([])
          expect(inspected.meta).toEqual([])
          // Retrying still fails; the journal is never rewritten or pruned.
          yield* service.reconcile
          expect((yield* service.status)._tag).toBe("failed")
          expect(yield* journal.entries).toHaveLength(2)
        }),
      )
    }),
  )

  it.live("rolls back a rebuild clear atomically when a write fails", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("rebuild-atomic")
      const journalDatabase = uniqueDatabase("rebuild-atomic-journal")
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      const fault = { remaining: 0 }
      const domain = draftDomain({ failWriteOnce: fault })
      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* projection(
            journal,
            database,
            journalDatabase,
            domain,
          )
          yield* service.started
          yield* importEntries(journal, remoteId, [
            remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
            remoteEntry(2_000, 2, BookmarkRow.set(bookmark("bear", 2))),
          ])
          yield* service.reconcile
          const before = yield* inspect(database)
          const generation = before.meta[0]?.generation
          yield* deleteRow(database, "fox")
          fault.remaining = 1
          yield* service.reconcile
          expect((yield* service.status)._tag).toBe("failed")
          const failed = yield* inspect(database)
          // The clear is part of the same aborted transaction.
          expect(failed.rows.map((row) => row.characterId)).toEqual(["bear"])
          expect(failed.ledger).toEqual(before.ledger)
          expect(failed.meta).toEqual(before.meta)
          yield* service.reconcile
          expect((yield* service.status)._tag).toBe("ready")
          expect(yield* readSorted(service)).toEqual([
            bookmark("bear", 2),
            bookmark("fox", 1),
          ])
          const recovered = yield* inspect(database)
          expect(recovered.meta[0]?.generation).not.toBe(generation)
        }),
      )
    }),
  )

  it.live(
    "persists the binding, reuses the generation, and blocks a mismatch",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const database = uniqueDatabase("identity")
        const journalDatabase = uniqueDatabase("identity-journal")
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const expected = bindingToken({ database, journalDatabase, storeId })
        yield* importEntries(journal, remoteId, [
          remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
        ])
        let firstGeneration = ""
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            yield* service.started
            const inspected = yield* inspect(database)
            expect(inspected.meta[0]?.binding).toBe(expected)
            firstGeneration = inspected.meta[0]?.generation ?? ""
            expect(firstGeneration).not.toBe("")
          }),
        )
        // Reopening with the same journal and rows reuses the generation.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            yield* service.started
            const inspected = yield* inspect(database)
            expect(inspected.meta[0]?.generation).toBe(firstGeneration)
          }),
        )
        // An explicit derived rebuild never reuses it.
        yield* deleteRow(database, "fox")
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            yield* service.reconcile
            const rebuilt = yield* inspect(database)
            expect(rebuilt.meta[0]?.generation).not.toBe(firstGeneration)
            expect(rebuilt.meta[0]?.binding).toBe(expected)
          }),
        )
        // A different persisted binding is a fail-closed identity mismatch.
        yield* withSchema(database, (qb) =>
          qb.from(ProjectionMetaTable.tableName).upsert({
            namespace: storeId,
            binding: "other-binding",
            generation: "other-generation",
            schemaVersion: 2,
            rowCount: 1,
            rowDigest: digestRows([["fox", 1]]),
            updatedAt: 1,
          }),
        )
        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            yield* service.reconcile
            const status = yield* service.status
            expect(status._tag).toBe("blocked")
            if (status._tag === "blocked")
              expect(status.reason._tag).toBe("bindingMismatch")
            expect(Exit.isFailure(yield* Effect.exit(service.read))).toBe(true)
          }),
        )
      }),
  )

  it.live("resets are explicitly closed until P03b", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const service = yield* projection(
        journal,
        uniqueDatabase("reset"),
        uniqueDatabase("reset-journal"),
      )
      yield* service.started
      const exit = yield* Effect.exit(service.reset)
      expect(Exit.isFailure(exit)).toBe(true)
      if (Exit.isFailure(exit)) {
        const error = Cause.findErrorOption(exit.cause)
        expect(error._tag).toBe("Some")
        if (error._tag === "Some")
          expect(error.value._tag).toBe("ProjectionResetClosed")
      }
    }),
  )
})

/**
 * Simulate another tab applying the same pending entry to the projection while
 * this materializer holds the journal lock but has not opened its transaction.
 */
const externalApply = (database: string, row: Bookmark, entryId: string) =>
  withSchema(database, (qb) =>
    qb.withTransaction({
      tables: [
        BookmarkProjectionTable.tableName,
        ProgressTable.tableName,
        ProjectionMetaTable.tableName,
      ],
      mode: "readwrite",
    })(
      Effect.gen(function* () {
        const current = yield* qb
          .from(ProjectionMetaTable.tableName)
          .select()
          .equals(storeId)
        const meta = current[0]
        if (meta === undefined) return yield* Effect.die("no meta")
        yield* qb.from(BookmarkProjectionTable.tableName).upsert(row)
        yield* qb.from(ProgressTable.tableName).upsert({
          namespace: storeId,
          entryId,
          event: BookmarkRow.tag,
          primaryKey: row.characterId,
          appliedAt: Date.now(),
        })
        const rows = yield* qb.from(BookmarkProjectionTable.tableName).select()
        yield* qb.from(ProjectionMetaTable.tableName).upsert({
          ...meta,
          rowCount: rows.length,
          rowDigest: digestRows(
            rows.map(
              (value) =>
                [value.characterId, value.createdAt.getTime()] as const,
            ),
          ),
          updatedAt: Date.now(),
        })
      }),
    ),
  )

describe("projection version migration", () => {
  it.live(
    "upgrades a P02 cache and rebuilds derived state from the journal",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("migration")
        const journalDatabase = uniqueDatabase("migration-journal")
        const journal = yield* EventJournal.makeMemory
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        yield* importEntries(journal, remoteId, [
          remoteEntry(1_000, 1, BookmarkRow.set(bookmark("fox", 1))),
        ])

        // Create the version-1 (P02) database with its legacy ledger shape.
        const legacySchema = IndexedDbDatabase.make(
          IndexedDbVersion.make(BookmarkProjectionTable, LegacyProgressTable),
          (api) =>
            Effect.gen(function* () {
              yield* api.createObjectStore(BookmarkProjectionTable.tableName)
              yield* api.createObjectStore(LegacyProgressTable.tableName)
              yield* api.createIndex(
                LegacyProgressTable.tableName,
                "byNamespace",
              )
            }),
        )
        yield* Effect.gen(function* () {
          const qb = yield* legacySchema.getQueryBuilder
          yield* qb
            .from(BookmarkProjectionTable.tableName)
            .upsert(bookmark("fox", 1))
          yield* qb.from(LegacyProgressTable.tableName).upsert({
            namespace: storeId,
            entryId: "legacy-entry",
            appliedAt: 1,
          })
        }).pipe(
          Effect.provide(
            legacySchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
          ),
        )

        yield* Effect.scoped(
          Effect.gen(function* () {
            const service = yield* projection(
              journal,
              database,
              journalDatabase,
            )
            expect(yield* readSorted(service)).toEqual([bookmark("fox", 1)])
            expect((yield* service.status)._tag).toBe("ready")
            const inspected = yield* inspect(database)
            expect(inspected.ledger).toHaveLength(1)
            expect(inspected.ledger[0]?.entryId).not.toBe("legacy-entry")
            expect(inspected.ledger[0]?.event).toBe(BookmarkRow.tag)
            expect(inspected.meta).toHaveLength(1)
            expect(yield* journal.entries).toHaveLength(1)
          }),
        )
      }),
  )
})
