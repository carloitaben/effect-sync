import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbQueryBuilder,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import { assert, describe, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Hash from "effect/Hash"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Queue from "effect/Queue"
import * as Reactivity from "effect/reactivity/Reactivity"
import * as Schema from "effect/Schema"
import * as SchemaGetter from "effect/SchemaGetter"
import * as SchemaIssue from "effect/SchemaIssue"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"

// P01 probes. These exercise the installed Effect 4.1.5 IndexedDB modules and
// Reactivity against fake-indexeddb. They are capability evidence, not browser
// transaction-timing evidence; the Playwright probe covers the latter.

const layerFakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let databaseCounter = 0
const uniqueDatabase = () =>
  `p01-probe-${Date.now()}-${databaseCounter++}-${Math.random().toString(36).slice(2)}`

class Limits extends Context.Service<Limits, { readonly max: number }>()(
  "P01/Limits",
) {}

const LimitedBody = Schema.String.pipe(
  Schema.decodeTo(Schema.String, {
    encode: SchemaGetter.transformEffect((value) =>
      Effect.gen(function* () {
        const { max } = yield* Limits
        if (value.length > max) {
          return yield* Effect.fail(
            new SchemaIssue.InvalidValue({
              message: `body longer than ${max}`,
            }),
          )
        }
        return value
      }),
    ),
    decode: SchemaGetter.String(),
  }),
)

const Note = IndexedDbTable.make({
  name: "notes",
  schema: Schema.Struct({
    id: Schema.String,
    owner: Schema.String,
    rank: Schema.Finite,
    body: Schema.String,
  }),
  keyPath: "id",
  indexes: {
    byOwner: "owner",
    byOwnerRank: ["owner", "rank"],
  },
})

const LimitedNote = IndexedDbTable.make({
  name: "notes",
  schema: Schema.Struct({
    id: Schema.String,
    owner: Schema.String,
    rank: Schema.Finite,
    body: LimitedBody,
  }),
  keyPath: "id",
})

const Meta = IndexedDbTable.make({
  name: "meta",
  schema: Schema.Struct({
    key: Schema.String,
    value: Schema.String,
  }),
  keyPath: "key",
})

const V1 = IndexedDbVersion.make(Note, Meta)

const makeDatabase = (migrateIndexes: boolean) =>
  class Database extends IndexedDbDatabase.make(V1, (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore("notes")
      yield* api.createIndex("notes", "byOwner")
      if (migrateIndexes) {
        yield* api.createIndex("notes", "byOwnerRank")
      }
      yield* api.createObjectStore("meta")
    }),
  ) {}

const NotesOnly = makeDatabase(false)
const NotesWithCompound = makeDatabase(true)

const provideDatabase = (database: typeof NotesOnly, name: string) =>
  Effect.provide(database.layer(name).pipe(Layer.provide(layerFakeIndexedDb)))

const note = (id: string, owner: string, rank: number, body = "ok") => ({
  id,
  owner,
  rank,
  body,
})

class RawPutError extends Data.TaggedError("RawPutError")<{
  readonly cause: unknown
}> {}

const rawPut = (
  database: string,
  store: string,
  value: unknown,
): Effect.Effect<void, RawPutError> =>
  Effect.callback((resume) => {
    const request = indexedDB.open(database)
    request.onerror = () =>
      resume(
        Effect.fail(new RawPutError({ cause: request.error ?? "open failed" })),
      )
    request.onsuccess = () => {
      const db = request.result
      const transaction = db.transaction(store, "readwrite")
      transaction.objectStore(store).put(value)
      transaction.oncomplete = () => {
        db.close()
        resume(Effect.void)
      }
      transaction.onerror = transaction.onabort = () => {
        db.close()
        resume(
          Effect.fail(
            new RawPutError({ cause: transaction.error ?? "raw put failed" }),
          ),
        )
      }
    }
  })

describe("Effect 4.1.5 IndexedDB capability probes (fake-indexeddb)", () => {
  it.effect(
    "declares indexes but creates them only in migrations, and supports indexed ranges, pagination, and first",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder

        yield* api
          .from("notes")
          .insertAll([
            note("a", "alice", 1),
            note("b", "alice", 2),
            note("c", "bob", 1),
          ])
        yield* api.from("notes").upsert(note("d", "bob", 2))

        const storeNames = yield* api.use((db) =>
          [...db.objectStoreNames].sort(),
        )
        const indexes = yield* api.use((db) => [
          ...db.transaction("notes").objectStore("notes").indexNames,
        ])
        const compound = yield* api
          .from("notes")
          .select("byOwnerRank")
          .between(["alice"], ["alice", []])
        const page = yield* api
          .from("notes")
          .select()
          .offset(1)
          .limit(2)
          .stream({ chunkSize: 1 })
          .pipe(Stream.runCollect)
        const first = yield* api.from("notes").select().first()
        const count = yield* api.from("notes").count("byOwner").equals("bob")
        const deleted = yield* api.from("notes").delete("byOwner").equals("bob")
        const remaining = yield* api.from("notes").select()

        assert.deepStrictEqual(storeNames, ["meta", "notes"])
        assert.deepStrictEqual(indexes, ["byOwner", "byOwnerRank"])
        assert.deepStrictEqual(
          compound.map((row) => row.id),
          ["a", "b"],
        )
        assert.deepStrictEqual(
          [...page].map((row) => row.id),
          ["b", "c"],
        )
        assert.strictEqual(first.id, "a")
        assert.strictEqual(count, 2)
        assert.deepStrictEqual(deleted, undefined)
        assert.deepStrictEqual(
          remaining.map((row) => row.id),
          ["a", "b"],
        )
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.effect(
    "does not create a declared index unless the migration does",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesOnly.getQueryBuilder
        const indexes = yield* api.use((db) => [
          ...db.transaction("notes").objectStore("notes").indexNames,
        ])
        assert.deepStrictEqual(indexes, ["byOwner"])
      }).pipe(provideDatabase(NotesOnly, database))
    },
  )

  it.effect(
    "fails encoding without writing and reports decoding failures from stored rows",
    () => {
      const database = uniqueDatabase()
      const limits = Layer.succeed(Limits, { max: 4 })
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder

        const wrongType = yield* Effect.exit(
          api
            .from("notes")
            .insert({ id: 1, owner: "alice", rank: 1, body: "ok" } as any),
        )
        const afterFailure = yield* api.from("notes").select()

        const effectful = yield* Effect.exit(
          Schema.encodeUnknownEffect(LimitedNote.tableSchema)({
            id: "a",
            owner: "alice",
            rank: 1,
            body: "too long",
          }).pipe(Effect.provide(limits)),
        )

        yield* api.from("notes").insert(note("b", "alice", 1, "short"))
        yield* rawPut(database, "notes", {
          id: "bad",
          owner: "alice",
          rank: 1,
          body: 42,
        })
        const decoded = yield* Effect.exit(api.from("notes").select())

        assert.strictEqual(wrongType._tag, "Failure")
        assert.deepStrictEqual(afterFailure, [])
        assert.strictEqual(effectful._tag, "Failure")
        assert.strictEqual(decoded._tag, "Failure")
        if (Exit.isFailure(decoded)) {
          const error = Option.getOrThrow(Cause.findErrorOption(decoded.cause))
          assert.strictEqual(error._tag, "IndexedDbQueryError")
          assert.strictEqual(error.reason, "DecodeError")
        }
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.effect(
    "supports filter, reverse, indexed range delete, clear, and clearAll",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder
        yield* api
          .from("notes")
          .insertAll([
            note("a", "alice", 1),
            note("b", "alice", 2),
            note("c", "bob", 1),
          ])

        const reversed = yield* api.from("notes").select().reverse().limit(2)
        const filtered = yield* api
          .from("notes")
          .select()
          .filter((row) => row.rank === 1)
        yield* api.from("notes").delete("byOwner").gte("bob")
        const afterDelete = yield* api.from("notes").select()
        yield* api.from("notes").clear
        const afterClear = yield* api.from("notes").select()
        yield* api.from("meta").upsert({ key: "k", value: "v" })
        yield* api.clearAll
        const meta = yield* api.from("meta").select()

        assert.deepStrictEqual(
          reversed.map((row) => row.id),
          ["c", "b"],
        )
        assert.deepStrictEqual(
          filtered.map((row) => row.id),
          ["a", "c"],
        )
        assert.deepStrictEqual(
          afterDelete.map((row) => row.id),
          ["a", "b"],
        )
        assert.deepStrictEqual(afterClear, [])
        assert.deepStrictEqual(meta, [])
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.effect(
    "commits and rolls back multi-store withTransaction writes together",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder

        const failed = yield* Effect.result(
          api.withTransaction({
            tables: ["notes", "meta"],
            mode: "readwrite",
          })(
            Effect.gen(function* () {
              yield* api.from("notes").upsert(note("rolled-back", "alice", 1))
              yield* api.from("meta").upsert({ key: "state", value: "bad" })
              return yield* Effect.fail("rollback")
            }),
          ),
        )
        assert.strictEqual(failed._tag, "Failure")
        const notesAfterRollback = yield* api.from("notes").select()
        const metaAfterRollback = yield* api.from("meta").select()
        assert.deepStrictEqual(notesAfterRollback, [])
        assert.deepStrictEqual(metaAfterRollback, [])

        yield* api.withTransaction({
          tables: ["notes", "meta"],
          mode: "readwrite",
        })(
          Effect.gen(function* () {
            yield* api.from("notes").upsert(note("committed", "alice", 1))
            yield* api.from("meta").upsert({ key: "state", value: "ok" })
          }),
        )
        assert.deepStrictEqual(
          (yield* api.from("notes").select()).map((row) => row.id),
          ["committed"],
        )
        assert.deepStrictEqual(
          (yield* api.from("meta").select()).map((row) => row.value),
          ["ok"],
        )
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.effect(
    "native reactive select emits the initial result and repeats on invalidation without equality suppression",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder
        const db = yield* IndexedDbDatabase.IndexedDbDatabase
        yield* api.from("notes").insert(note("a", "alice", 1))

        const fiber = yield* api
          .from("notes")
          .select()
          .reactive()
          .pipe(
            Stream.take(2),
            Stream.runCollect,
            Effect.forkChild({ startImmediately: true }),
          )
        yield* Effect.yieldNow
        yield* db.reactivity.invalidate(["notes"])
        const emissions = yield* Fiber.join(fiber)

        assert.deepStrictEqual(
          [...emissions].map((rows) => rows.map((row) => row.id)),
          [["a"], ["a"]],
        )
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.effect(
    "native reactiveQueue yields the initial result and reruns on invalidation",
    () => {
      const database = uniqueDatabase()
      return Effect.scoped(
        Effect.gen(function* () {
          const api = yield* NotesWithCompound.getQueryBuilder
          const db = yield* IndexedDbDatabase.IndexedDbDatabase
          yield* api.from("notes").insert(note("a", "alice", 1))
          const queue = yield* api.from("notes").select().reactiveQueue()

          const first = yield* Queue.take(queue)
          yield* db.reactivity.invalidate(["notes"])
          const second = yield* Queue.take(queue)

          assert.deepStrictEqual(
            [first, second].map((rows) => rows.map((row) => row.id)),
            [["a"], ["a"]],
          )
        }),
      ).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.effect(
    "invalidates after request success but before transaction completion",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder
        const db = yield* IndexedDbDatabase.IndexedDbDatabase
        const events: Array<string> = []
        const remove = db.reactivity.registerUnsafe(["notes"], () => {
          events.push("invalidated")
        })

        yield* api.withTransaction({
          tables: ["notes"],
          mode: "readwrite",
        })(
          Effect.gen(function* () {
            const transaction =
              yield* IndexedDbQueryBuilder.IndexedDbTransaction
            transaction.addEventListener("complete", () => {
              events.push("complete")
            })
            yield* api
              .from("notes")
              .upsert(note("a", "alice", 1))
              .invalidate()
            events.push("mutation-resolved")
          }),
        )
        remove()

        assert.deepStrictEqual(events, [
          "invalidated",
          "mutation-resolved",
          "complete",
        ])
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.live(
    "an async gap inside withTransaction commits partway and fails the later write",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder
        const exit = yield* api
          .withTransaction({ tables: ["notes"], mode: "readwrite" })(
            Effect.gen(function* () {
              yield* api.from("notes").upsert(note("before-gap", "alice", 1))
              yield* Effect.sleep("20 millis")
              yield* api.from("notes").upsert(note("after-gap", "alice", 2))
            }),
          )
          .pipe(Effect.exit, Effect.timeoutOption("1 second"))

        const notes = yield* api.from("notes").select()
        assert.isTrue(Option.isSome(exit))
        if (Option.isSome(exit)) {
          assert.strictEqual(exit.value._tag, "Failure")
          if (Exit.isFailure(exit.value)) {
            assert.isTrue(
              exit.value.cause.reasons.some(Cause.isDieReason),
              "the later write is a defect, not an IndexedDbQueryError",
            )
          }
        }
        assert.deepStrictEqual(
          notes.map((row) => row.id),
          ["before-gap"],
        )
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.live(
    "interrupting after native completion cannot roll back the already committed write",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder
        const committed = yield* Deferred.make<void>()
        const fiber = yield* api
          .withTransaction({ tables: ["notes"], mode: "readwrite" })(
            Effect.gen(function* () {
              yield* api.from("notes").upsert(note("committed", "alice", 1))
              const transaction =
                yield* IndexedDbQueryBuilder.IndexedDbTransaction
              transaction.addEventListener("complete", () => {
                Deferred.doneUnsafe(committed, Effect.void)
              })
              yield* Deferred.await(committed)
              return yield* Effect.never
            }),
          )
          .pipe(Effect.forkChild({ startImmediately: true }))

        yield* Deferred.await(committed)
        yield* Effect.yieldNow
        yield* Effect.exit(Fiber.interrupt(fiber))
        const notes = yield* api.from("notes").select()
        assert.deepStrictEqual(
          notes.map((row) => row.id),
          ["committed"],
        )
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )
})

describe("Reactivity key and query probes (installed 4.1.5)", () => {
  it.effect(
    "array keys match only themselves; record keys also match their collection key",
    () =>
      Effect.gen(function* () {
        const reactivity = yield* Reactivity.make
        const seen: Array<string> = []
        reactivity.registerUnsafe(["array-key"], () => {
          seen.push("array")
        })
        reactivity.registerUnsafe({ "record-key": ["a"] }, () => {
          seen.push("collection")
        })
        reactivity.registerUnsafe(["record-key:a"], () => {
          seen.push("entity-a")
        })

        yield* reactivity.invalidate(["array-key"])
        assert.deepStrictEqual(seen, ["array"])

        seen.length = 0
        yield* reactivity.invalidate(["record-key"])
        assert.deepStrictEqual(seen, ["collection"])

        seen.length = 0
        yield* reactivity.invalidate({ "record-key": ["a"] })
        assert.deepStrictEqual(seen, ["collection", "entity-a"])
      }),
  )

  it.live(
    "First.reactive's default key does not observe a compound record invalidation",
    () => {
      const database = uniqueDatabase()
      return Effect.gen(function* () {
        const api = yield* NotesWithCompound.getQueryBuilder
        const db = yield* IndexedDbDatabase.IndexedDbDatabase
        yield* api.from("notes").insert(note("a", "alice", 1))

        const fiber = yield* api
          .from("notes")
          .select("byOwnerRank")
          .equals(["alice", 1])
          .first()
          .reactive()
          .pipe(
            Stream.take(2),
            Stream.runCollect,
            Effect.forkChild({ startImmediately: true }),
          )
        yield* Effect.yieldNow
        yield* db.reactivity.invalidate({ notes: [["alice", 1]] })
        const outcome = yield* Fiber.join(fiber).pipe(
          Effect.timeoutOption("100 millis"),
        )
        yield* Fiber.interrupt(fiber)

        assert.isTrue(Option.isNone(outcome))
      }).pipe(provideDatabase(NotesWithCompound, database))
    },
  )

  it.effect(
    "First.reactive's string default does not match record-form hashing for compound keys",
    () =>
      Effect.gen(function* () {
        const reactivity = yield* Reactivity.make
        const compound = ["owner", "id"]
        const selectDefault = `notes:${String(compound)}`
        const recordHash = `notes:${Hash.hash(compound)}`
        const seen: Array<string> = []
        reactivity.registerUnsafe([selectDefault], () => {
          seen.push("select-default")
        })

        yield* reactivity.invalidate({ notes: [compound] })
        assert.notStrictEqual(selectDefault, recordHash)
        assert.deepStrictEqual(seen, [])
      }),
  )

  it.live("coalesces invalidations during a running query into one rerun", () =>
    Effect.gen(function* () {
      const reactivity = yield* Reactivity.make
      const started = yield* Deferred.make<void>()
      const gate = yield* Deferred.make<void>()
      let runs = 0
      const queue = yield* reactivity.query(
        ["q"],
        Effect.gen(function* () {
          runs += 1
          Deferred.doneUnsafe(started, Effect.void)
          yield* Deferred.await(gate)
          return runs
        }),
      )

      yield* Deferred.await(started)
      yield* reactivity.invalidate(["q"])
      yield* reactivity.invalidate(["q"])
      yield* Deferred.succeed(gate, void 0)

      const values = [yield* Queue.take(queue), yield* Queue.take(queue)]
      const third = yield* Queue.take(queue).pipe(
        Effect.timeoutOption("30 millis"),
      )
      assert.deepStrictEqual(values, [1, 2])
      assert.isTrue(Option.isNone(third))
    }),
  )

  it.effect("stops a query permanently after failure and unregisters it", () =>
    Effect.gen(function* () {
      const reactivity = yield* Reactivity.make
      let runs = 0
      const queue = yield* reactivity.query(
        ["fails"],
        Effect.gen(function* () {
          runs += 1
          return yield* Effect.fail("boom")
        }),
      )

      const first = yield* Effect.exit(Queue.take(queue))
      yield* reactivity.invalidate(["fails"])
      yield* Effect.yieldNow
      assert.strictEqual(first._tag, "Failure")
      assert.strictEqual(runs, 1)
    }),
  )

  it.effect("scope disposal unregisters the query", () =>
    Effect.gen(function* () {
      const reactivity = yield* Reactivity.make
      const scope = yield* Scope.make()
      let runs = 0
      yield* reactivity
        .query(
          ["disposed"],
          Effect.sync(() => {
            runs += 1
            return runs
          }),
        )
        .pipe(Effect.provideService(Scope.Scope, scope))

      yield* Scope.close(scope, Exit.void)
      yield* reactivity.invalidate(["disposed"])
      yield* Effect.yieldNow
      assert.strictEqual(runs, 1)
    }),
  )

  it.effect("withBatch flushes collected invalidations on failure", () =>
    Effect.gen(function* () {
      const reactivity = yield* Reactivity.make
      const seen: Array<string> = []
      reactivity.registerUnsafe(["batched"], () => {
        seen.push("batched")
      })
      const exit = yield* reactivity
        .withBatch(
          Effect.gen(function* () {
            yield* reactivity.invalidate(["batched"])
            assert.deepStrictEqual(seen, [])
            return yield* Effect.fail("batch failed")
          }),
        )
        .pipe(Effect.exit)
      assert.strictEqual(exit._tag, "Failure")
      assert.deepStrictEqual(seen, ["batched"])
    }),
  )
})
