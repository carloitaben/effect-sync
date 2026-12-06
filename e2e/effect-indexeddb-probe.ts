import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbQueryBuilder,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import * as Cause from "effect/Cause"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Reactivity from "effect/reactivity/Reactivity"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import {
  makeAppliedEntries,
  makeJournalReplay,
} from "../src/replication/JournalReplay.ts"
import { makeJournalHintPoster } from "../src/sync/JournalHints.ts"

// P01 browser probe. Loaded with a dynamic import from e2e/effect-indexeddb.spec.ts
// so it uses the app's installed Effect 4.1.5 and the browser's real IndexedDB.

const Note = IndexedDbTable.make({
  name: "notes",
  schema: Schema.Struct({
    id: Schema.String,
    owner: Schema.String,
    rank: Schema.Finite,
  }),
  keyPath: "id",
  indexes: {
    byOwner: "owner",
    byOwnerRank: ["owner", "rank"],
  },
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

const schemaV1 = IndexedDbDatabase.make(V1, (api) =>
  Effect.gen(function* () {
    yield* api.createObjectStore("notes")
    yield* api.createIndex("notes", "byOwner")
    yield* api.createIndex("notes", "byOwnerRank")
    yield* api.createObjectStore("meta")
  }),
)

class Db extends schemaV1 {}

const Extra = IndexedDbTable.make({
  name: "extra",
  schema: Schema.Struct({
    key: Schema.String,
    value: Schema.String,
  }),
  keyPath: "key",
})

const V2 = IndexedDbVersion.make(Note, Meta, Extra)
const schemaV2 = schemaV1.add(V2, (_from, to) => to.createObjectStore("extra"))
class DbV2 extends schemaV2 {}

type ProbeSchema = {
  readonly layer: (
    name: string,
  ) => Layer.Layer<
    IndexedDbDatabase.IndexedDbDatabase,
    IndexedDbDatabase.IndexedDbDatabaseError,
    IndexedDb.IndexedDb
  >
}

type ProbeEffect<A, E = never> = Effect.Effect<
  A,
  E,
  IndexedDbDatabase.IndexedDbDatabase
>

const runWith = <A, E>(
  schema: ProbeSchema,
  database: string,
  effect: ProbeEffect<A, E>,
): Promise<A> =>
  Effect.runPromise(
    effect.pipe(
      Effect.provide(
        schema.layer(database).pipe(Layer.provide(IndexedDb.layerWindow)),
      ),
    ),
  )

const run = <A, E>(database: string, effect: ProbeEffect<A, E>): Promise<A> =>
  runWith(Db, database, effect)

const note = (id: string, owner: string, rank: number) => ({
  id,
  owner,
  rank,
})

const openRaw = (database: string, version?: number) =>
  Effect.promise(
    () =>
      new Promise<IDBDatabase>((resolve, reject) => {
        const request =
          version === undefined
            ? indexedDB.open(database)
            : indexedDB.open(database, version)
        request.onerror = () =>
          reject(request.error ?? new Error("open failed"))
        request.onsuccess = () => resolve(request.result)
      }),
  )

export const queryProbe = (database: string) =>
  run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder

      yield* api
        .from("notes")
        .insertAll([
          note("a", "alice", 1),
          note("b", "alice", 2),
          note("c", "bob", 1),
        ])
      yield* api.from("notes").upsert(note("d", "bob", 2))

      const stores = yield* api.use((db) => [...db.objectStoreNames].sort())
      const indexes = yield* api.use((db) => [
        ...db.transaction("notes").objectStore("notes").indexNames,
      ])
      const byKey = yield* api.from("notes").select()
      const byOwner = yield* api.from("notes").select("byOwner").equals("bob")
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
      yield* api.from("notes").delete("byOwner").equals("bob").limit(1)
      const remaining = yield* api.from("notes").select()

      return {
        stores,
        indexes,
        byKey: byKey.map((row) => row.id),
        byOwner: byOwner.map((row) => row.id),
        compound: compound.map((row) => row.id),
        page: [...page].map((row) => row.id),
        first: first.id,
        count,
        remaining: remaining.map((row) => row.id),
      }
    }),
  )

export const transactionProbe = (database: string) =>
  run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder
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
          const transaction = yield* IndexedDbQueryBuilder.IndexedDbTransaction
          transaction.addEventListener("complete", () => {
            events.push("complete")
          })
          yield* api
            .from("notes")
            .upsert(note("invalidation", "alice", 1))
            .invalidate()
          events.push("mutation-resolved")
        }),
      )
      remove()

      const failed = yield* Effect.exit(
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
      const afterRollback = yield* api.from("notes").select()
      const metaAfterRollback = yield* api.from("meta").select()

      yield* api.withTransaction({
        tables: ["notes", "meta"],
        mode: "readwrite",
      })(
        Effect.gen(function* () {
          yield* api.from("notes").upsert(note("committed", "alice", 2))
          yield* api.from("meta").upsert({ key: "state", value: "ok" })
        }),
      )

      const committed = yield* Deferred.make<void>()
      const fiber = yield* api
        .withTransaction({ tables: ["notes"], mode: "readwrite" })(
          Effect.gen(function* () {
            yield* api
              .from("notes")
              .upsert(note("interrupted-after-commit", "alice", 3))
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

      const afterInterrupt = yield* api.from("notes").select()
      const meta = yield* api.from("meta").select()

      return {
        events,
        failed: failed._tag,
        afterRollback: afterRollback.map((row) => row.id),
        metaAfterRollback: metaAfterRollback.map((row) => row.key),
        afterCommit: afterInterrupt.map((row) => row.id),
        meta: meta.map((row) => row.key),
      }
    }),
  )

export const asyncGapProbe = (database: string) =>
  run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder
      const exit = yield* api
        .withTransaction({ tables: ["notes"], mode: "readwrite" })(
          Effect.gen(function* () {
            yield* api.from("notes").upsert(note("before-gap", "alice", 1))
            yield* Effect.sleep("50 millis")
            yield* api.from("notes").upsert(note("after-gap", "alice", 2))
          }),
        )
        .pipe(Effect.exit, Effect.timeoutOption("2 seconds"))

      const notes = yield* api.from("notes").select()
      const failure =
        Option.isSome(exit) && Exit.isFailure(exit.value)
          ? { died: exit.value.cause.reasons.some(Cause.isDieReason) }
          : { died: false }

      return {
        timedOut: Option.isNone(exit),
        failure,
        notes: notes.map((row) => row.id),
      }
    }),
  )

const nestedMarkers = () =>
  (window as any).__p01Nested ?? {
    markerBeforeOuter: false,
    outerBody: false,
    innerBody: false,
    returned: false,
    error: null as string | null,
  }

export const startNestedTransactionProbe = (database: string) => {
  ;(window as any).__p01Nested = nestedMarkers()
  const promise = run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder
      ;(window as any).__p01Nested.markerBeforeOuter = true
      yield* api.withTransaction({
        tables: ["notes"],
        mode: "readwrite",
      })(
        Effect.gen(function* () {
          ;(window as any).__p01Nested.outerBody = true
          yield* api.from("notes").upsert(note("outer", "alice", 1))
          yield* api.withTransaction({
            tables: ["meta"],
            mode: "readwrite",
          })(
            Effect.gen(function* () {
              ;(window as any).__p01Nested.innerBody = true
              yield* api.from("meta").upsert({ key: "inner", value: "yes" })
            }),
          )
        }),
      )
      ;(window as any).__p01Nested.returned = true
    }),
  )
  promise.catch((error: unknown) => {
    ;(window as any).__p01Nested.error = String(error)
  })
  return true
}

export const readNestedTransactionProbe = () => nestedMarkers()

const postRequestMarkers = () =>
  (window as any).__p01Hang ?? {
    entered: false,
    writeCompleted: false,
    bodyCompleted: false,
    returned: false,
    error: null as string | null,
  }

export const startPostRequestSuspensionProbe = (database: string) => {
  ;(window as any).__p01Hang = postRequestMarkers()
  const promise = run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder
      ;(window as any).__p01Hang.entered = true
      yield* api.withTransaction({ tables: ["notes"], mode: "readwrite" })(
        Effect.gen(function* () {
          yield* api.from("notes").upsert(note("before-suspension", "alice", 1))
          ;(window as any).__p01Hang.writeCompleted = true
          yield* Effect.sleep("100 millis")
          ;(window as any).__p01Hang.bodyCompleted = true
        }),
      )
      ;(window as any).__p01Hang.returned = true
    }),
  )
  promise.catch((error: unknown) => {
    ;(window as any).__p01Hang.error = String(error)
  })
  return true
}

export const readPostRequestSuspensionProbe = () => postRequestMarkers()

export const sameTabHintProbe = (database: string) =>
  Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const refreshed = yield* Deferred.make<void>()
        yield* makeJournalReplay(
          database,
          journal,
          makeAppliedEntries(),
          () => Effect.void,
          (effect) => effect,
          undefined,
          () => Deferred.succeed(refreshed, void 0),
        )
        yield* Effect.yieldNow
        const post = yield* makeJournalHintPoster(database)
        yield* post
        const result = yield* Deferred.await(refreshed).pipe(
          Effect.timeoutOption("1 second"),
        )
        return Option.isSome(result)
      }),
    ),
  )

export const upgradeProbe = async (database: string) => {
  await run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder
      const db = yield* IndexedDbDatabase.IndexedDbDatabase
      yield* api.from("notes").upsert(note("before-upgrade", "alice", 1))
      // Make the release explicit so a version 2 open in the same tick does not
      // race the layer finalizer.
      db.database.current.close()
      yield* Effect.sleep("50 millis")
    }),
  )
  return runWith(
    DbV2,
    database,
    Effect.gen(function* () {
      const api = yield* DbV2.getQueryBuilder
      const rows = yield* api.from("notes").select()
      const stores = yield* api.use((db) => [...db.objectStoreNames].sort())
      const version = yield* api.use((db) => db.version)
      yield* api.from("extra").upsert({ key: "k", value: "v" })
      return { rows: rows.map((row) => row.id), stores, version }
    }),
  )
}

export const rebuildProbe = (database: string) =>
  run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder
      const db = yield* IndexedDbDatabase.IndexedDbDatabase
      yield* api.from("notes").upsert(note("before-rebuild", "alice", 1))
      yield* db.rebuild
      const rows = yield* api.from("notes").select()
      const version = yield* api.use((database) => database.version)
      return { rows: rows.map((row) => row.id), version }
    }),
  )

export const blockedUpgradeProbe = (database: string) =>
  run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder
      yield* api.from("notes").upsert(note("before-upgrade", "alice", 1))
      const result = yield* Effect.promise(
        () =>
          new Promise<string>((resolve) => {
            const request = indexedDB.open(database, 2)
            request.onblocked = () => resolve("blocked")
            request.onerror = () => resolve("error")
            request.onsuccess = () => {
              request.result.close()
              resolve("upgraded")
            }
          }),
      ).pipe(Effect.timeoutOption("1500 millis"))
      return {
        result: Option.isSome(result) ? result.value : "timeout",
      }
    }),
  )

export const blockedRebuildProbe = (database: string) =>
  run(
    database,
    Effect.gen(function* () {
      const api = yield* Db.getQueryBuilder
      const db = yield* IndexedDbDatabase.IndexedDbDatabase
      yield* api
        .from("notes")
        .upsert(note("before-blocked-rebuild", "alice", 1))
      const other = yield* openRaw(database)
      const rebuild = yield* db.rebuild.pipe(
        Effect.timeoutOption("1000 millis"),
      )
      other.close()
      return {
        timedOut: Option.isNone(rebuild),
      }
    }),
  )

export const installReactivityProbe = async () => {
  const reactivity = await Effect.runPromise(Reactivity.make)
  let invalidations = 0
  reactivity.registerUnsafe(["cross-tab-probe"], () => {
    invalidations += 1
  })
  ;(window as any).__p01Reactivity = {
    reactivity,
    invalidations: () => invalidations,
  }
  return true
}

export const invalidateReactivityProbe = async () => {
  const probe = (window as any).__p01Reactivity as
    | {
        reactivity: Reactivity.Reactivity
        invalidations: () => number
      }
    | undefined
  if (probe === undefined) throw new Error("probe not installed")
  await Effect.runPromise(probe.reactivity.invalidate(["cross-tab-probe"]))
  return probe.invalidations()
}

export const readReactivityProbe = () => {
  const probe = (window as any).__p01Reactivity as
    | { invalidations: () => number }
    | undefined
  return probe?.invalidations() ?? -1
}
