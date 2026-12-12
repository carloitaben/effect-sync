import {
  IndexedDb,
  IndexedDbDatabase,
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
  accountProjectionDatabase,
} from "../src/app/AppDatabase.ts"
import { BookmarkProjectionTable } from "../src/bookmarks/BookmarkProjection.ts"
import { CharacterProjectionTable } from "../src/character/CharacterProjection.ts"
import { DirectoryCacheTable } from "../src/directory/Cache.ts"
import { PreferenceProjectionTable } from "../src/preferences/PreferenceProjection.ts"
import { inspectPendingEntries } from "../src/replication/JournalReplay.ts"
import {
  ProjectionMetaTable,
  ProjectionProgressTable,
} from "../src/replication/projection/ProjectionSchema.ts"
import {
  installJournalGlobals,
  makeJournal,
} from "./bookmark-materializer-harness.ts"
import {
  appProjectionV1DirectoryCache,
  appProjectionV1Inventory,
  inspectAppProjection,
  seedAppProjectionV1,
} from "./fixtures/app-projection-v1.ts"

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
  return IndexedDbVersion.make(
    bookmarkWithMigrationIndex,
    ProjectionProgressTable,
    ProjectionMetaTable,
    CharacterProjectionTable,
    DirectoryCacheTable,
    PreferenceProjectionTable,
    added,
  )
}

const physicalInventory = (tables: ReadonlyMap<string, unknown>) =>
  [...tables.values()]
    .map((entry) => {
      const table = entry as {
        tableName: string
        keyPath: IDBObjectStore["keyPath"]
        indexes?: Record<string, IDBIndex["keyPath"]>
      }
      return {
        name: table.tableName,
        keyPath: table.keyPath,
        autoIncrement: false,
        indexes: Object.entries(table.indexes ?? {})
          .map(([name, keyPath]) => ({
            name,
            keyPath,
            unique: false,
            multiEntry: false,
          }))
          .sort((a, b) => a.name.localeCompare(b.name)),
      }
    })
    .sort((a, b) => a.name.localeCompare(b.name))

const nativeVersion = (schema: IndexedDbDatabase.Any): number => {
  let version = 0
  let current: IndexedDbDatabase.Any | undefined = schema
  while (current !== undefined) {
    version++
    current = current.previous
  }
  return version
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
          yield* to.createIndex(
            BookmarkProjectionTable.tableName,
            "byMigration",
          )
        }),
      )
      yield* Effect.promise(() => seedAppProjectionV1(name))
      yield* Effect.provide(
        schema,
        Layer.provide(schema.layer(name), indexedDb),
      )
      // Open the target schema to trigger and verify the actual native upgrade.
      const db = yield* Effect.promise(() => open(name))
      expect(db.version).toBe(nativeVersion(schema))
      expect(db.objectStoreNames.contains(added.tableName)).toBe(true)
      expect(inspectAppProjection(db)).toEqual(
        physicalInventory(version.tables),
      )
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
              .get(appProjectionV1DirectoryCache.key)
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(value).toEqual(appProjectionV1DirectoryCache)
      db.close()
      indexedDB.deleteDatabase(name)
    }),
  )

  it.live("aborts failed schema edits and can retry from the old version", () =>
    Effect.gen(function* () {
      const name = `migration-abort-${Math.random()}`
      const added = table("migration-retry")
      yield* Effect.promise(() => seedAppProjectionV1(name))
      const failingVersion = nextVersion(added)
      const failedSchema = AppProjectionSchema.add(
        failingVersion,
        (_from, to) =>
          Effect.gen(function* () {
            yield* to.createObjectStore(added.tableName)
            yield* to.createIndex(
              BookmarkProjectionTable.tableName,
              "byMigration",
            )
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
      expect(inspectAppProjection(prior)).toEqual(
        [...appProjectionV1Inventory].sort((a, b) =>
          a.name.localeCompare(b.name),
        ),
      )
      expect(prior.objectStoreNames.contains(added.tableName)).toBe(false)
      const oldValue = yield* Effect.promise(
        () =>
          new Promise((resolve, reject) => {
            const request = prior
              .transaction(DirectoryCacheTable.tableName)
              .objectStore(DirectoryCacheTable.tableName)
              .get(appProjectionV1DirectoryCache.key)
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(oldValue).toEqual(appProjectionV1DirectoryCache)
      prior.close()
      const retrySchema = AppProjectionSchema.add(failingVersion, (_from, to) =>
        Effect.gen(function* () {
          yield* to.createObjectStore(added.tableName)
          yield* to.createIndex(
            BookmarkProjectionTable.tableName,
            "byMigration",
          )
        }),
      )
      yield* Effect.provide(
        retrySchema,
        Layer.provide(retrySchema.layer(name), indexedDb),
      )
      const retried = yield* Effect.promise(() => open(name))
      expect(retried.version).toBe(nativeVersion(retrySchema))
      expect(retried.objectStoreNames.contains(added.tableName)).toBe(true)
      const retained = yield* Effect.promise(
        () =>
          new Promise((resolve, reject) => {
            const request = retried
              .transaction(DirectoryCacheTable.tableName)
              .objectStore(DirectoryCacheTable.tableName)
              .get(appProjectionV1DirectoryCache.key)
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(retained).toEqual(appProjectionV1DirectoryCache)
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
      yield* Effect.promise(() => seedAppProjectionV1(projectionName))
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
      expect(upgraded.version).toBe(nativeVersion(AppProjectionSchema))
      upgraded.close()
      indexedDB.deleteDatabase(projectionName)
      indexedDB.deleteDatabase(journalName)
    }),
  )
})
