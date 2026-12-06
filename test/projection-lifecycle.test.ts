import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbQueryBuilder,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  BookmarkProjectionDomain,
  BookmarkProjectionTable,
} from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, type Bookmark } from "../src/bookmarks/Bookmarks.ts"
import {
  bindingToken,
  digestRows,
  ProjectionMetaTable,
  ProjectionRepairRefused,
  ProjectionResetTable,
  ProgressTable,
  makeProjection,
  makeProjectionWriteGate,
  namespacedTable,
  ProjectionTableConfigError,
  type ProjectionResetGate,
} from "../src/replication/Projection.ts"
import {
  makeProjectionDatabase,
  ProjectionSessionError,
  type ProjectionDatabase,
} from "../src/replication/ProjectionDatabase.ts"
import {
  AccountProjectionSchema,
  AccountProjectionVersion,
  LegacyBookmarkTable,
  makeAccountProjection,
} from "../src/sync/AccountProjection.ts"

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let counter = 0
const uniqueDatabase = (label: string) =>
  `p03c-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

const storeFor = (name: string) =>
  EventLogMessage.StoreId.make(`bookmarks:${name}`)

const bookmarkPayload = (bookmark: Bookmark) =>
  Schema.encodeSync(SchemaBinary.toCodec(BookmarkRow.payload))(
    BookmarkRow.set(bookmark).payload,
  )

const writeBookmark = (
  journal: EventJournal.EventJournal["Service"],
  characterId: string,
  msecs = 1,
) =>
  journal.writeMany({
    entries: [
      {
        event: BookmarkRow.tag,
        primaryKey: characterId,
        payload: bookmarkPayload({ characterId, createdAt: new Date(msecs) }),
      },
    ],
    effect: () => Effect.void,
  })

const journalLayer = (journal: EventJournal.EventJournal["Service"]) =>
  Layer.succeed(EventJournal.EventJournal, journal)

interface ResourceOptions {
  readonly owner: ProjectionDatabase<typeof AccountProjectionVersion>
  readonly journal: EventJournal.EventJournal["Service"]
  readonly storeId: EventLogMessage.StoreId
  readonly journalDatabase: string
  readonly resetGate?: ProjectionResetGate
}

const resource = (options: ResourceOptions) =>
  makeProjection(BookmarkProjectionDomain, {
    database: options.owner,
    journalDatabase: options.journalDatabase,
    storeId: options.storeId,
    journal: () => journalLayer(options.journal),
    ...(options.resetGate === undefined
      ? {}
      : { resetGate: options.resetGate }),
  })

const inspect = <A, E>(
  database: string,
  f: (
    qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<
      typeof AccountProjectionVersion
    >,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const qb = yield* AccountProjectionSchema.getQueryBuilder
    return yield* f(qb)
  }).pipe(
    Effect.provide(
      AccountProjectionSchema.layer(database).pipe(
        Layer.provide(fakeIndexedDb),
      ),
    ),
    Effect.catchTag("IndexedDbDatabaseError", (error) => Effect.die(error)),
  )

const rawPut = (
  database: string,
  table: string,
  value: Record<string, unknown>,
) =>
  inspect(database, (qb) =>
    Effect.callback<void, Error>((resume) => {
      const tx = qb.database.current.transaction([table], "readwrite")
      tx.objectStore(table).put(value)
      tx.oncomplete = () => resume(Effect.void)
      tx.onerror = () =>
        resume(Effect.fail(tx.error ?? new Error("raw put failed")))
    }),
  )

const deleteNamespaceRows = (
  database: string,
  storeId: EventLogMessage.StoreId,
) =>
  inspect(database, (qb) =>
    BookmarkProjectionTable.clear(qb, storeId).pipe(Effect.orDie),
  )

const readNamespaceRows = (
  database: string,
  storeId: EventLogMessage.StoreId,
) =>
  inspect(database, (qb) =>
    BookmarkProjectionTable.read(qb, storeId).pipe(Effect.orDie),
  )

const projectPersisted = (database: string, storeId: EventLogMessage.StoreId) =>
  inspect(database, (qb) =>
    Effect.all({
      rows: BookmarkProjectionTable.read(qb, storeId).pipe(Effect.orDie),
      ledger: qb
        .from(ProgressTable.tableName)
        .select("byNamespace")
        .equals(storeId),
      meta: qb.from(ProjectionMetaTable.tableName).select().equals(storeId),
      reset: qb.from(ProjectionResetTable.tableName).select().equals(storeId),
    }),
  )

const mutableResetGate = (marker = false) => {
  let scheduled = marker
  return {
    gate: {
      request: Effect.sync(() => {
        scheduled = true
      }),
      scheduled: Effect.sync(() => scheduled),
    } satisfies ProjectionResetGate,
    set: (value: boolean) => {
      scheduled = value
    },
  }
}

const expectDefectTag = <E>(exit: Exit.Exit<unknown, E>, tag: string) => {
  expect(Exit.isFailure(exit)).toBe(true)
  if (Exit.isFailure(exit)) {
    const defect = Cause.findDefect(exit.cause)
    expect(defect._tag).toBe("Success")
    if (defect._tag === "Success")
      expect((defect.success as { readonly _tag?: unknown })._tag).toBe(tag)
  }
}

describe("account projection lifecycle (fake IndexedDB)", () => {
  it.live(
    "opens once lazily and shares the connection with the write gate",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("lazy")
        const opens: Array<string> = []
        const factory = {
          open(name: string, version?: number) {
            opens.push(name)
            return version === undefined
              ? indexedDB.open(name)
              : indexedDB.open(name, version)
          },
        } as unknown as IDBFactory
        const tracked = Layer.succeed(
          IndexedDb.IndexedDb,
          IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
        )
        const journalA = yield* EventJournal.makeMemory
        const journalB = yield* EventJournal.makeMemory
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeProjectionDatabase({
              database,
              schema: AccountProjectionSchema,
              indexedDb: tracked,
            })
            // Construction and scope building open nothing.
            expect(opens).toEqual([])
            const a = yield* resource({
              owner,
              journal: journalA,
              storeId: storeFor("a"),
              journalDatabase: uniqueDatabase("journal-a"),
            })
            const b = yield* resource({
              owner,
              journal: journalB,
              storeId: storeFor("b"),
              journalDatabase: uniqueDatabase("journal-b"),
            })
            const gate = yield* makeProjectionWriteGate({
              database: owner,
              storeId: storeFor("a"),
              scheduled: Effect.succeed(false),
            })
            yield* writeBookmark(journalA, "fox")
            yield* a.reconcile
            yield* writeBookmark(journalB, "bear")
            yield* b.reconcile
            yield* gate.check
            expect(opens).toHaveLength(1)
            expect(yield* a.read).toHaveLength(1)
            expect(yield* b.read).toHaveLength(1)
          }),
        )
      }),
  )

  it.live(
    "two resources sharing one row table isolate read/write/rebuild/reset/repair",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("isolation")
        const journalDatabaseA = uniqueDatabase("journal-a")
        const journalDatabaseB = uniqueDatabase("journal-b")
        const storeA = storeFor("a")
        const storeB = storeFor("b")
        const journalA = yield* EventJournal.makeMemory
        const journalB = yield* EventJournal.makeMemory
        const gate = mutableResetGate().gate
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeProjectionDatabase({
              database,
              schema: AccountProjectionSchema,
              indexedDb: fakeIndexedDb,
            })
            const a = yield* resource({
              owner,
              journal: journalA,
              storeId: storeA,
              journalDatabase: journalDatabaseA,
              resetGate: gate,
            })
            const b = yield* resource({
              owner,
              journal: journalB,
              storeId: storeB,
              journalDatabase: journalDatabaseB,
            })
            yield* writeBookmark(journalA, "fox", 1)
            yield* writeBookmark(journalB, "bear", 2)
            yield* a.reconcile
            yield* b.reconcile
            expect(yield* a.read).toMatchObject([
              { characterId: "fox", createdAt: new Date(1) },
            ])
            expect(yield* b.read).toMatchObject([
              { characterId: "bear", createdAt: new Date(2) },
            ])
            const beforeB = yield* projectPersisted(database, storeB)

            // A derived-row rebuild clears only A's namespace.
            yield* deleteNamespaceRows(database, storeA)
            yield* a.reconcile
            expect((yield* a.status)._tag).toBe("ready")
            expect(yield* a.read).toHaveLength(1)
            expect(yield* readNamespaceRows(database, storeB)).toMatchObject([
              { characterId: "bear" },
            ])

            // A explicit repair cannot touch B either.
            yield* rawPut(database, ProjectionMetaTable.tableName, {
              namespace: String(storeA),
            })
            const repaired = yield* a.repair({
              binding: bindingToken({
                database,
                journalDatabase: journalDatabaseA,
                storeId: storeA,
              }),
            })
            expect(repaired._tag).toBe("repaired")
            expect(yield* a.read).toHaveLength(1)

            // A reset fences and clears only A's namespace.
            const reset = yield* a.reset
            expect(reset).toEqual({ _tag: "pending", phase: "requested" })
            expect(yield* readNamespaceRows(database, storeA)).toEqual([])
            expect(yield* readNamespaceRows(database, storeB)).toMatchObject([
              { characterId: "bear" },
            ])
            // The sibling resource still materializes and serves reads.
            yield* writeBookmark(journalB, "wolf", 3)
            yield* b.reconcile
            expect(yield* b.read).toHaveLength(2)
            expect((yield* b.status)._tag).toBe("ready")

            // B's ledger/meta/rows are untouched by A's fence.
            const afterA = yield* projectPersisted(database, storeB)
            expect(afterA.rows).toHaveLength(2)
            expect(afterA.ledger).toHaveLength(beforeB.ledger.length + 1)
            expect(
              afterA.meta.map((row) => [row.binding, row.generation]),
            ).toEqual(beforeB.meta.map((row) => [row.binding, row.generation]))
          }),
        )
      }),
  )

  it.live("rejects a domain that declares a control table", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const database = uniqueDatabase("control-guard")
      const broken: typeof BookmarkProjectionDomain = {
        ...BookmarkProjectionDomain,
        stores: [
          {
            table: ProgressTable.tableName as never,
            clear: () => Effect.void,
          },
        ],
      }
      yield* Effect.scoped(
        Effect.gen(function* () {
          const owner = yield* makeProjectionDatabase({
            database,
            schema: AccountProjectionSchema,
            indexedDb: fakeIndexedDb,
          })
          const exit = yield* Effect.exit(
            makeProjection(broken, {
              database: owner,
              journalDatabase: uniqueDatabase("journal"),
              storeId: storeFor("guard"),
              journal: () => journalLayer(journal),
            }),
          )
          expectDefectTag(exit, "ProjectionError")
        }),
      )
    }),
  )

  it.live(
    "a native version addition preserves other resource rows and zero handlers",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("additive")
        const journalDatabase = uniqueDatabase("journal")
        const storeId = storeFor("bookmark")
        const featureTable = IndexedDbTable.make({
          name: "test-feature-resource",
          schema: Schema.Struct({
            namespace: Schema.String,
            id: Schema.String,
          }),
          keyPath: ["namespace", "id"],
        })
        const testVersion = IndexedDbVersion.make(
          BookmarkProjectionTable.definition,
          ProgressTable,
          ProjectionMetaTable,
          ProjectionResetTable,
          featureTable,
        )
        const testSchema = AccountProjectionSchema.add(
          testVersion,
          (_from, toApi) => toApi.createObjectStore(featureTable.tableName),
        )
        const journal = yield* EventJournal.makeMemory
        yield* writeBookmark(journal, "fox", 4)
        let handlers = 0
        let firstGeneration: string | undefined
        const counting: typeof BookmarkProjectionDomain = {
          ...BookmarkProjectionDomain,
          prepare: (input) =>
            BookmarkProjectionDomain.prepare(input).pipe(
              Effect.tap(() =>
                Effect.sync(() => {
                  handlers += 1
                }),
              ),
            ),
        }
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeProjectionDatabase({
              database,
              schema: AccountProjectionSchema,
              indexedDb: fakeIndexedDb,
            })
            const projection = yield* makeProjection(counting, {
              database: owner,
              journalDatabase,
              storeId,
              journal: () => journalLayer(journal),
            })
            yield* projection.reconcile
            const before = yield* inspect(database, (qb) =>
              qb.from(ProjectionMetaTable.tableName).select().equals(storeId),
            )
            expect(before[0]?.schemaVersion).toBe(2)
            firstGeneration = before[0]?.generation
            expect(handlers).toBe(1)
          }),
        )
        // Reopen through the additive v5 test schema: no bookmark rebuild and
        // no handler replay; the native version is ahead of the content version.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeProjectionDatabase({
              database,
              schema: testSchema,
              indexedDb: fakeIndexedDb,
            })
            const projection = yield* makeProjection(counting, {
              database: owner,
              journalDatabase,
              storeId,
              journal: () => journalLayer(journal),
            })
            expect(yield* projection.read).toMatchObject([
              { characterId: "fox" },
            ])
            const status = yield* projection.status
            expect(status._tag).toBe("ready")
            if (status._tag === "ready") expect(status.appliedEntries).toBe(0)
            expect(handlers).toBe(1)
            // The native version moved to 5 while the bookmark content
            // `schemaVersion` and generation stayed put.
            const after = yield* Effect.gen(function* () {
              const qb = yield* testSchema.getQueryBuilder
              return yield* qb
                .from(ProjectionMetaTable.tableName)
                .select()
                .equals(storeId)
            }).pipe(
              Effect.provide(
                testSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
              ),
              Effect.orDie,
            )
            expect(after[0]?.schemaVersion).toBe(2)
            expect(after[0]?.generation).toBe(firstGeneration)
          }),
        )
      }),
  )

  it.live("fences reads after a versionchange and requires reload", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("versionchange")
      const journal = yield* EventJournal.makeMemory
      yield* writeBookmark(journal, "fox", 1)
      const extra = IndexedDbTable.make({
        name: "feature",
        schema: Schema.Struct({ id: Schema.String }),
        keyPath: "id",
      })
      const higher = AccountProjectionSchema.add(
        IndexedDbVersion.make(
          BookmarkProjectionTable.definition,
          ProgressTable,
          ProjectionMetaTable,
          ProjectionResetTable,
          extra,
        ),
        (_from, toApi) => toApi.createObjectStore(extra.tableName),
      )
      yield* Effect.scoped(
        Effect.gen(function* () {
          const owner = yield* makeProjectionDatabase({
            database,
            schema: AccountProjectionSchema,
            indexedDb: fakeIndexedDb,
          })
          const projection = yield* resource({
            owner,
            journal,
            storeId: storeFor("versionchange"),
            journalDatabase: uniqueDatabase("journal"),
          })
          yield* projection.reconcile
          expect(yield* projection.read).toHaveLength(1)
          // A mounted query is woken by the session transition, not left on a
          // stale last success.
          const wake = yield* Stream.runHead(projection.healthChanges).pipe(
            Effect.forkChild,
          )
          // Another tab upgrades the shared database.
          const upgraded = yield* Effect.exit(
            Effect.gen(function* () {
              const qb = yield* higher.getQueryBuilder
              return qb
            }).pipe(
              Effect.provide(
                higher.layer(database).pipe(Layer.provide(fakeIndexedDb)),
              ),
            ),
          )
          expect(Exit.isSuccess(upgraded)).toBe(true)
          const status = yield* projection.status
          expect(status._tag).toBe("reloadRequired")
          if (status._tag === "reloadRequired") {
            expect(status.reason._tag).toBe("VersionChange")
            if (status.reason._tag === "VersionChange")
              expect(status.reason.newVersion).toBe(5)
          }
          const read = yield* Effect.exit(projection.read)
          expectDefectTag(read, "ProjectionSessionError")
          const woken = yield* Fiber.join(wake).pipe(Effect.timeout("1 second"))
          expect(Option.isSome(woken)).toBe(true)
          // No automatic reconnect: acquire stays typed-failed.
          const acquire = yield* Effect.exit(owner.acquire)
          expect(Exit.isFailure(acquire)).toBe(true)
          if (Exit.isFailure(acquire)) {
            const error = Cause.findErrorOption(acquire.cause)
            expect(error._tag).toBe("Some")
            if (error._tag === "Some")
              expect(error.value).toBeInstanceOf(ProjectionSessionError)
          }
          expect((yield* owner.session)._tag).toBe("ReloadRequired")
        }),
      )
    }),
  )

  it.live("stale code opening a newer database is VersionTooNew", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("too-new")
      const extra = IndexedDbTable.make({
        name: "feature",
        schema: Schema.Struct({ id: Schema.String }),
        keyPath: "id",
      })
      const higher = AccountProjectionSchema.add(
        IndexedDbVersion.make(
          BookmarkProjectionTable.definition,
          ProgressTable,
          ProjectionMetaTable,
          ProjectionResetTable,
          extra,
        ),
        (_from, toApi) => toApi.createObjectStore(extra.tableName),
      )
      yield* Effect.gen(function* () {
        yield* higher.getQueryBuilder
      }).pipe(
        Effect.provide(
          higher.layer(database).pipe(Layer.provide(fakeIndexedDb)),
        ),
      )
      const journal = yield* EventJournal.makeMemory
      let opens = 0
      const counting = {
        open(name: string, version?: number) {
          opens += 1
          return version === undefined
            ? indexedDB.open(name)
            : indexedDB.open(name, version)
        },
      } as unknown as IDBFactory
      yield* Effect.scoped(
        Effect.gen(function* () {
          const owner = yield* makeProjectionDatabase({
            database,
            schema: AccountProjectionSchema,
            indexedDb: Layer.succeed(
              IndexedDb.IndexedDb,
              IndexedDb.make({ indexedDB: counting, IDBKeyRange }),
            ),
          })
          const projection = yield* resource({
            owner,
            journal,
            storeId: storeFor("too-new"),
            journalDatabase: uniqueDatabase("journal"),
          })
          yield* projection.started
          const status = yield* projection.status
          expect(status._tag).toBe("reloadRequired")
          if (status._tag === "reloadRequired")
            expect(status.reason._tag).toBe("VersionTooNew")
          expect(opens).toBe(1)
          expectDefectTag(
            yield* Effect.exit(projection.read),
            "ProjectionSessionError",
          )
        }),
      )
    }),
  )

  it.live("releases once, removes the listener, and marks Released", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("release")
      const journal = yield* EventJournal.makeMemory
      const closes: Array<string> = []
      const factory = {
        open(name: string, version?: number) {
          const request =
            version === undefined
              ? indexedDB.open(name)
              : indexedDB.open(name, version)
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
      const scope = yield* Scope.make()
      const owner = yield* makeProjectionDatabase({
        database,
        schema: AccountProjectionSchema,
        indexedDb: Layer.succeed(
          IndexedDb.IndexedDb,
          IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
        ),
      }).pipe(Effect.provideService(Scope.Scope, scope))
      const projection = yield* resource({
        owner,
        journal,
        storeId: storeFor("release"),
        journalDatabase: uniqueDatabase("journal"),
      }).pipe(Effect.provideService(Scope.Scope, scope))
      yield* projection.reconcile
      expect(closes).toHaveLength(0)
      yield* Scope.close(scope, Exit.void)
      expect(closes).toHaveLength(1)
      expect((yield* owner.session)._tag).toBe("Released")
    }),
  )

  it.live(
    "repair refuses healthy, authority loss, binding and journal faults",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("repair-refusals")
        const journalDatabase = uniqueDatabase("repair-journal")
        const storeId = storeFor("repair")
        const journal = yield* EventJournal.makeMemory
        const expected = bindingToken({ database, journalDatabase, storeId })
        const gate = mutableResetGate().gate
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeProjectionDatabase({
              database,
              schema: AccountProjectionSchema,
              indexedDb: fakeIndexedDb,
            })
            const projection = yield* resource({
              owner,
              journal,
              storeId,
              journalDatabase,
              resetGate: gate,
            })
            yield* writeBookmark(journal, "fox", 1)
            yield* projection.reconcile
            // Healthy state is not a repair target.
            const healthy = yield* Effect.exit(
              projection.repair({ binding: expected }),
            )
            expect(Exit.isFailure(healthy)).toBe(true)
            if (Exit.isFailure(healthy)) {
              const error = Cause.findErrorOption(healthy.cause)
              if (error._tag === "Some")
                expect(error.value).toBeInstanceOf(ProjectionRepairRefused)
            }
            // Wrong identity is refused before any clear.
            const wrong = yield* Effect.exit(
              projection.repair({ binding: "someone-else" }),
            )
            expect(Exit.isFailure(wrong)).toBe(true)
            // Corrupt meta + readable journal repairs only with the bound intent.
            yield* rawPut(database, ProjectionMetaTable.tableName, {
              namespace: String(storeId),
            })
            const repaired = yield* projection.repair({ binding: expected })
            expect(repaired._tag).toBe("repaired")
            expect(yield* projection.read).toHaveLength(1)
          }),
        )
        // Authority loss: a readable ledger id missing from the journal.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeProjectionDatabase({
              database,
              schema: AccountProjectionSchema,
              indexedDb: fakeIndexedDb,
            })
            const brokenJournal = EventJournal.EventJournal.of({
              ...journal,
              entries: Effect.succeed([]),
            })
            const projection = yield* resource({
              owner,
              journal: brokenJournal,
              storeId,
              journalDatabase,
            })
            const refused = yield* Effect.exit(
              projection.repair({
                binding: bindingToken({ database, journalDatabase, storeId }),
              }),
            )
            expect(Exit.isFailure(refused)).toBe(true)
            if (Exit.isFailure(refused)) {
              const error = Cause.findErrorOption(refused.cause)
              expect(error._tag).toBe("Some")
              if (error._tag === "Some")
                expect(error.value).toMatchObject({ reason: "authorityLoss" })
            }
            // Reads stay fenced; repair never clears the authority tripwire.
            expectDefectTag(
              yield* Effect.exit(projection.read),
              "ProjectionBlocked",
            )
          }),
        )
        // Unreadable journal cannot authorize a rebuild.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeProjectionDatabase({
              database,
              schema: AccountProjectionSchema,
              indexedDb: fakeIndexedDb,
            })
            const unreadable = EventJournal.EventJournal.of({
              ...journal,
              entries: Effect.fail(
                new EventJournal.EventJournalError({
                  method: "entries",
                  cause: new Error("unreadable"),
                }),
              ),
            })
            const projection = yield* resource({
              owner,
              journal: unreadable,
              storeId,
              journalDatabase,
            })
            const refused = yield* Effect.exit(
              projection.repair({
                binding: bindingToken({ database, journalDatabase, storeId }),
              }),
            )
            if (Exit.isFailure(refused)) {
              const error = Cause.findErrorOption(refused.cause)
              if (error._tag === "Some")
                expect(error.value).toMatchObject({
                  reason: "journalUnreadable",
                })
            }
          }),
        )
      }),
  )

  it.live(
    "repair refuses a marker-only pending reset and changes nothing",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("repair-marker")
        const journalDatabase = uniqueDatabase("repair-marker-journal")
        const storeId = storeFor("repair-marker")
        const journal = yield* EventJournal.makeMemory
        const reset = mutableResetGate()
        const expected = bindingToken({ database, journalDatabase, storeId })
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeProjectionDatabase({
              database,
              schema: AccountProjectionSchema,
              indexedDb: fakeIndexedDb,
            })
            const projection = yield* resource({
              owner,
              journal,
              storeId,
              journalDatabase,
              resetGate: reset.gate,
            })
            yield* writeBookmark(journal, "fox", 1)
            yield* projection.reconcile
            const before = yield* projectPersisted(database, storeId)
            const journalBefore = (yield* journal.entries).length
            // A legacy raw marker with no durable reset row still counts as a
            // pending reset.
            reset.set(true)
            const refused = yield* Effect.exit(
              projection.repair({ binding: expected }),
            )
            expect(Exit.isFailure(refused)).toBe(true)
            if (Exit.isFailure(refused)) {
              const error = Cause.findErrorOption(refused.cause)
              expect(error._tag).toBe("Some")
              if (error._tag === "Some")
                expect(error.value).toMatchObject({
                  reason: { _tag: "resetPending", phase: "unfenced" },
                })
            }
            const after = yield* projectPersisted(database, storeId)
            expect(after).toEqual(before)
            expect((yield* journal.entries).length).toBe(journalBefore)
            expect(yield* reset.gate.scheduled).toBe(true)
          }),
        )
      }),
  )

  it.live(
    "a pending v3 reset survives the v4 namespacing migration and completes",
    () =>
      Effect.gen(function* () {
        const phases = ["needs-request", "requested"] as const
        for (const phase of phases) {
          const database = uniqueDatabase(`v3-${phase}`)
          const journalDatabase = uniqueDatabase(`v3-${phase}-journal`)
          const storeId = storeFor(`v3-${phase}`)
          const journal = yield* EventJournal.makeMemory
          yield* writeBookmark(journal, "fox", 1)
          yield* writeBookmark(journal, "bear", 2)
          const entries = yield* journal.entries
          const binding = bindingToken({ database, journalDatabase, storeId })
          const v3Schema = AccountProjectionSchema.previous!
          yield* Effect.gen(function* () {
            const qb = yield* v3Schema.getQueryBuilder
            yield* qb
              .from(LegacyBookmarkTable.tableName)
              .upsert({ characterId: "fox", createdAt: new Date(1) })
            yield* qb
              .from(LegacyBookmarkTable.tableName)
              .upsert({ characterId: "bear", createdAt: new Date(2) })
            yield* qb.from(ProgressTable.tableName).upsertAll(
              entries.map((entry) => ({
                namespace: String(storeId),
                entryId: entry.idString,
                event: entry.event,
                primaryKey: entry.primaryKey,
                appliedAt: 1,
              })),
            )
            yield* qb.from(ProjectionMetaTable.tableName).upsert({
              namespace: storeId,
              binding,
              generation: "v3-generation",
              schemaVersion: 2,
              rowCount: 2,
              rowDigest: digestRows([
                ["fox", 1],
                ["bear", 2],
              ]),
              updatedAt: 1,
            })
            yield* qb.from(ProjectionResetTable.tableName).upsert({
              phase,
              namespace: storeId,
              binding,
              token: "v3-token",
              requestedAt: 1,
              phaseAt: 1,
            })
          }).pipe(
            Effect.provide(
              v3Schema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
            ),
          )
          const reset = mutableResetGate()
          if (phase === "requested") reset.set(true)
          yield* Effect.scoped(
            Effect.gen(function* () {
              const owner = yield* makeProjectionDatabase({
                database,
                schema: AccountProjectionSchema,
                indexedDb: fakeIndexedDb,
              })
              const projection = yield* resource({
                owner,
                journal,
                storeId,
                journalDatabase,
                resetGate: reset.gate,
              })
              yield* projection.started
              yield* projection.reconcile
              const pending = yield* projectPersisted(database, storeId)
              // The old un-namespaced rows are gone; the pending reset row and
              // the authoritative journal are preserved.
              expect(pending.rows).toEqual([])
              expect(pending.reset[0]?.phase).toBe("requested")
              expect(pending.reset[0]?.token).toBe("v3-token")
              expect((yield* journal.entries).length).toBe(2)
              expect((yield* Effect.exit(projection.read))._tag).toBe("Failure")
              const status = yield* projection.status
              expect(status._tag).toBe("blocked")
              if (status._tag === "blocked")
                expect(status.reason).toMatchObject({
                  _tag: "resetPending",
                  phase: "requested",
                })
              // The platform consumer finished: the marker disappears and the
              // completion replays the same journal ids with a fresh generation.
              reset.set(false)
              yield* projection.reconcile
              expect((yield* projection.status)._tag).toBe("ready")
              const completed = yield* projectPersisted(database, storeId)
              expect(completed.reset).toEqual([])
              expect(
                completed.rows.map((row) => row.characterId).sort(),
              ).toEqual(["bear", "fox"])
              expect(completed.ledger.map((row) => row.entryId).sort()).toEqual(
                entries.map((entry) => entry.idString).sort(),
              )
              expect(completed.meta[0]?.generation).not.toBe("v3-generation")
              expect((yield* journal.entries).length).toBe(2)
            }),
          )
        }
      }),
  )

  it.live("repair refuses a pending reset and preserves the phase", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("repair-reset")
      const journalDatabase = uniqueDatabase("journal-reset")
      const storeId = storeFor("repair-reset")
      const journal = yield* EventJournal.makeMemory
      const gate = mutableResetGate().gate
      yield* Effect.scoped(
        Effect.gen(function* () {
          const owner = yield* makeProjectionDatabase({
            database,
            schema: AccountProjectionSchema,
            indexedDb: fakeIndexedDb,
          })
          const projection = yield* resource({
            owner,
            journal,
            storeId,
            journalDatabase,
            resetGate: gate,
          })
          yield* writeBookmark(journal, "fox", 1)
          yield* projection.reconcile
          yield* projection.reset
          const refused = yield* Effect.exit(
            projection.repair({
              binding: bindingToken({ database, journalDatabase, storeId }),
            }),
          )
          expect(Exit.isFailure(refused)).toBe(true)
          if (Exit.isFailure(refused)) {
            const error = Cause.findErrorOption(refused.cause)
            expect(error._tag).toBe("Some")
            if (error._tag === "Some")
              expect(error.value).toMatchObject({
                reason: { _tag: "resetPending" },
              })
          }
          const reset = yield* inspect(database, (qb) =>
            qb.from(ProjectionResetTable.tableName).select().equals(storeId),
          )
          expect(reset[0]?.phase).toBe("requested")
        }),
      )
    }),
  )

  it.live("classifies injected quota and unavailable opens, once", () =>
    Effect.gen(function* () {
      const quotaAttempts = { count: 0 }
      const quotaSchema = {
        layer: () =>
          Layer.effect(
            IndexedDbDatabase.IndexedDbDatabase,
            Effect.suspend(() => {
              quotaAttempts.count += 1
              return Effect.fail(
                new IndexedDbDatabase.IndexedDbDatabaseError({
                  reason: "OpenError",
                  cause: { name: "QuotaExceededError" },
                }),
              )
            }),
          ) as never,
        getQueryBuilder: Effect.die("unused"),
      }
      yield* Effect.scoped(
        Effect.gen(function* () {
          const owner = yield* makeProjectionDatabase({
            database: uniqueDatabase("quota"),
            schema: quotaSchema as never,
            indexedDb: fakeIndexedDb,
          })
          yield* Effect.exit(owner.acquire)
          yield* Effect.exit(owner.acquire)
          const session = yield* owner.session
          expect(session._tag).toBe("Failed")
          if (session._tag === "Failed") expect(session.reason).toBe("Quota")
          expect(quotaAttempts.count).toBe(1)
        }),
      )
      yield* Effect.scoped(
        Effect.gen(function* () {
          const missingSchema = {
            layer: () =>
              Layer.effect(
                IndexedDbDatabase.IndexedDbDatabase,
                Effect.die(new Error("window.indexedDB is not available")),
              ) as never,
            getQueryBuilder: Effect.die("unused"),
          }
          const owner = yield* makeProjectionDatabase({
            database: uniqueDatabase("unavailable"),
            schema: missingSchema as never,
            indexedDb: fakeIndexedDb,
          })
          yield* Effect.exit(owner.acquire)
          const session = yield* owner.session
          expect(session._tag).toBe("Failed")
          if (session._tag === "Failed")
            expect(session.reason).toBe("Unavailable")
        }),
      )
    }),
  )
})

describe("resource row adapter boundary", () => {
  it("rejects a Model row schema that declares the reserved namespace field", () => {
    const CollisionRow = Schema.Struct({
      namespace: Schema.String,
      id: Schema.String,
    })
    const collide = () =>
      namespacedTable({
        name: "collision-row",
        // @ts-expect-error namespace is reserved by the storage adapter
        schema: CollisionRow,
        key: "id",
      })
    expect(collide).toThrow(ProjectionTableConfigError)
    try {
      collide()
    } catch (error) {
      expect(error).toMatchObject({
        _tag: "ProjectionTableConfigError",
        table: "collision-row",
        field: "namespace",
      })
      expect(String((error as Error).message)).toContain(
        'reserves row field "namespace"',
      )
    }
    // A valid Model schema is unchanged and keeps the native tuple key/index.
    const valid = namespacedTable({
      name: "valid-row",
      schema: Schema.Struct({ id: Schema.String, createdAt: Schema.Date }),
      key: "id",
    })
    expect(valid.tableName).toBe("valid-row")
    expect(valid.definition.keyPath).toEqual(["namespace", "id"])
    expect(valid.definition.indexes).toEqual({ byNamespace: "namespace" })
  })
})

describe("account projection composition", () => {
  it.live("makeAccountProjection constructs without opening", () =>
    Effect.gen(function* () {
      const opens: Array<string> = []
      const factory = {
        open(name: string, version?: number) {
          opens.push(name)
          return version === undefined
            ? indexedDB.open(name)
            : indexedDB.open(name, version)
        },
      } as unknown as IDBFactory
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* makeAccountProjection({
            database: uniqueDatabase("pure"),
            indexedDb: Layer.succeed(
              IndexedDb.IndexedDb,
              IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
            ),
          })
          expect(opens).toEqual([])
        }),
      )
    }),
  )
})
