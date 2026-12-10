import {
  IndexedDb,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  AppProjectionSchema,
  AppProjectionVersion,
  accountProjectionDatabase,
} from "../src/app/AppDatabase.ts"
import { BookmarkProjectionTable } from "../src/bookmarks/BookmarkProjection.ts"
import { DirectoryCacheTable } from "../src/directory/Cache.ts"
import { inspectPendingEntries } from "../src/replication/JournalReplay.ts"
import {
  installJournalGlobals,
  makeJournal,
} from "./bookmark-materializer-harness.ts"

const table = (name: string) =>
  IndexedDbTable.make({
    name,
    schema: Schema.Struct({ id: Schema.String }),
    keyPath: "id",
  })

const bookmarkWithMigrationIndex = IndexedDbTable.make({
  name: BookmarkProjectionTable.tableName,
  schema: BookmarkProjectionTable.tableSchema,
  keyPath: BookmarkProjectionTable.keyPath,
  indexes: { ...BookmarkProjectionTable.indexes, byMigration: "namespace" },
})

const nextVersion = (added: ReturnType<typeof table>) => {
  const tables = [...AppProjectionVersion.tables.values()].map((current) =>
    current.tableName === BookmarkProjectionTable.tableName
      ? bookmarkWithMigrationIndex
      : current,
  )
  return IndexedDbVersion.make(...([...tables, added] as any))
}

const open = (name: string, version?: number) =>
  new Promise<IDBDatabase>((resolve, reject) => {
    const request =
      version === undefined
        ? indexedDB.open(name)
        : indexedDB.open(name, version)
    request.onerror = () => reject(request.error)
    request.onsuccess = () => resolve(request.result)
  })

const seedV1 = (name: string) =>
  new Promise<void>((resolve, reject) => {
    const request = indexedDB.open(name, 1)
    request.onupgradeneeded = () => {
      for (const store of AppProjectionVersion.tables.values()) {
        const objectStore = request.result.createObjectStore(store.tableName)
        for (const [indexName, keyPath] of Object.entries(
          store.indexes ?? {},
        )) {
          objectStore.createIndex(indexName, keyPath as string)
        }
      }
    }
    request.onerror = () => reject(request.error)
    request.onsuccess = () => {
      const db = request.result
      const tx = db.transaction(DirectoryCacheTable.tableName, "readwrite")
      tx.objectStore(DirectoryCacheTable.tableName).put(
        { payload: "keep" },
        "singleton",
      )
      tx.oncomplete = () => {
        db.close()
        resolve()
      }
      tx.onerror = () => reject(tx.error)
    }
  })

const indexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

describe("application schema migration invariants", () => {
  it.live("adds a table and index through the native migration chain", () =>
    Effect.gen(function* () {
      const name = `migration-add-${Math.random()}`
      const added = table("migration-added")
      const version = nextVersion(added)
      const schema = AppProjectionSchema.add(version, (_from, to) =>
        Effect.gen(function* () {
          yield* to.createObjectStore(added.tableName)
          yield* (
            to.createIndex as (
              table: string,
              index: string,
            ) => Effect.Effect<IDBIndex>
          )(BookmarkProjectionTable.tableName, "byMigration")
        }),
      )
      yield* Effect.promise(() => seedV1(name))
      yield* Effect.provide(
        schema,
        Layer.provide(schema.layer(name), indexedDb),
      )
      // Open the target schema to trigger and verify the actual native upgrade.
      const db = yield* Effect.promise(() => open(name))
      expect(db.version).toBe(3)
      expect(db.objectStoreNames.contains(added.tableName)).toBe(true)
      expect(
        db
          .transaction(BookmarkProjectionTable.tableName)
          .objectStore(BookmarkProjectionTable.tableName)
          .indexNames.contains("byMigration"),
      ).toBe(true)
      const value = yield* Effect.promise(
        () =>
          new Promise((resolve, reject) => {
            const request = db
              .transaction(DirectoryCacheTable.tableName)
              .objectStore(DirectoryCacheTable.tableName)
              .get("singleton")
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(value).toEqual({ payload: "keep" })
      db.close()
      indexedDB.deleteDatabase(name)
    }),
  )

  it.live("aborts failed schema edits and can retry from the old version", () =>
    Effect.gen(function* () {
      const name = `migration-abort-${Math.random()}`
      const added = table("migration-retry")
      yield* Effect.promise(() => seedV1(name))
      const failingVersion = nextVersion(added)
      const failedSchema = AppProjectionSchema.add(
        failingVersion,
        (_from, to) =>
          Effect.gen(function* () {
            yield* to.createObjectStore(added.tableName)
            yield* (
              to.createIndex as (
                table: string,
                index: string,
              ) => Effect.Effect<IDBIndex>
            )(BookmarkProjectionTable.tableName, "byMigration")
            return yield* Effect.fail(new Error("migration failed"))
          }),
      )
      const failed = yield* Effect.exit(
        Effect.provide(
          failedSchema,
          Layer.provide(failedSchema.layer(name), indexedDb),
        ),
      )
      expect(failed._tag).toBe("Failure")
      const prior = yield* Effect.promise(() => open(name))
      expect(prior.version).toBe(1)
      expect(prior.objectStoreNames.contains(added.tableName)).toBe(false)
      const oldValue = yield* Effect.promise(
        () =>
          new Promise((resolve, reject) => {
            const request = prior
              .transaction(DirectoryCacheTable.tableName)
              .objectStore(DirectoryCacheTable.tableName)
              .get("singleton")
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(oldValue).toEqual({ payload: "keep" })
      prior.close()
      const retrySchema = AppProjectionSchema.add(failingVersion, (_from, to) =>
        Effect.gen(function* () {
          yield* to.createObjectStore(added.tableName)
          yield* (
            to.createIndex as (
              table: string,
              index: string,
            ) => Effect.Effect<IDBIndex>
          )(BookmarkProjectionTable.tableName, "byMigration")
        }),
      )
      yield* Effect.provide(
        retrySchema,
        Layer.provide(retrySchema.layer(name), indexedDb),
      )
      const retried = yield* Effect.promise(() => open(name))
      expect(retried.version).toBe(3)
      expect(retried.objectStoreNames.contains(added.tableName)).toBe(true)
      const retained = yield* Effect.promise(
        () =>
          new Promise((resolve, reject) => {
            const request = retried
              .transaction(DirectoryCacheTable.tableName)
              .objectStore(DirectoryCacheTable.tableName)
              .get("singleton")
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(retained).toEqual({ payload: "keep" })
      retried.close()
      indexedDB.deleteDatabase(name)
    }),
  )

  it.live("leaves journal checkpoints and persistent identity untouched", () =>
    Effect.gen(function* () {
      installJournalGlobals()
      const scope = yield* Scope.make()
      const journalName = `migration-journal-${Math.random()}`
      const journal = yield* Effect.provideService(
        makeJournal(journalName),
        Scope.Scope,
        scope,
      )
      const remoteId = EventJournal.makeRemoteIdUnsafe()
      yield* journal.write({
        event: "pending",
        primaryKey: "local",
        payload: new Uint8Array([1]),
        effect: () => Effect.void,
      })
      const remoteEntry = new EventJournal.Entry({
        id: EventJournal.makeEntryIdUnsafe({ msecs: 1 }),
        event: "downloaded",
        primaryKey: "remote",
        payload: new Uint8Array([2]),
      })
      yield* journal.writeFromRemote({
        remoteId,
        entries: [
          new EventJournal.RemoteEntry({
            remoteSequence: 4,
            entry: remoteEntry,
          }),
        ],
        effect: () => Effect.void,
      })
      const pendingBefore = yield* inspectPendingEntries(journal, remoteId)
      const identity = yield* Layer.build(
        Layer.provide(KeyValueStore.layerMemory, Layer.empty),
      )
      const persistent = Context.get(identity, KeyValueStore.KeyValueStore)
      yield* persistent.set("identity-sentinel", "unchanged")
      const identityBefore = yield* persistent.get("identity-sentinel")
      const account = { serverUrl: "https://example.test", userId: "migration" }
      const projectionName = accountProjectionDatabase(account)
      yield* Effect.promise(() => seedV1(projectionName))
      const schema = AppProjectionSchema.layer(projectionName).pipe(
        Layer.provide(indexedDb),
      )
      yield* Effect.provide(AppProjectionSchema, schema)
      const pendingAfter = yield* inspectPendingEntries(journal, remoteId)
      expect(pendingAfter.map((entry) => entry.idString)).toEqual(
        pendingBefore.map((entry) => entry.idString),
      )
      expect(yield* persistent.get("identity-sentinel")).toEqual(identityBefore)
      const entriesAfter = yield* journal.entries
      expect(entriesAfter.map((entry) => entry.idString).sort()).toEqual(
        [
          remoteEntry.idString,
          ...pendingBefore.map((entry) => entry.idString),
        ].sort(),
      )
      yield* Scope.close(scope, Exit.void)
      const upgraded = yield* Effect.promise(() => open(projectionName))
      expect(upgraded.version).toBe(2)
      upgraded.close()
      indexedDB.deleteDatabase(projectionName)
      indexedDB.deleteDatabase(journalName)
    }),
  )
})
