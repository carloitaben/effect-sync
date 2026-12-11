import { IndexedDb, IndexedDbDatabase } from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  AppProjectionSchema,
  AppProjectionVersion,
  accountProjectionDatabase,
} from "../src/app/AppDatabase.ts"
import { DirectoryCacheTable } from "../src/directory/Cache.ts"
import { ProjectionMetaTable } from "../src/replication/projection/ProjectionSchema.ts"
import {
  appProjectionV1DirectoryCache,
  appProjectionV1Inventory,
  appProjectionV1Metadata,
  inspectAppProjection,
  seedAppProjectionV1,
} from "./fixtures/app-projection-v1.ts"

const currentPhysicalInventory = () =>
  [...AppProjectionVersion.tables.values()]
    .map((table) => ({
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
    }))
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

describe("application IndexedDB schema evolution", () => {
  it.live("upgrades v1 stores in place and preserves the directory cache", () =>
    Effect.gen(function* () {
      const account = { serverUrl: "https://example.test", userId: "account" }
      const name = accountProjectionDatabase(account)
      yield* Effect.promise(() => seedAppProjectionV1(name))
      const historical = yield* Effect.promise(() => open(name))
      expect(historical.version).toBe(1)
      expect(inspectAppProjection(historical)).toEqual(
        [...appProjectionV1Inventory].sort((a, b) =>
          a.name.localeCompare(b.name),
        ),
      )
      historical.close()

      const layer = AppProjectionSchema.layer(
        accountProjectionDatabase(account),
      ).pipe(
        Layer.provide(
          Layer.succeed(
            IndexedDb.IndexedDb,
            IndexedDb.make({ indexedDB, IDBKeyRange }),
          ),
        ),
      )
      yield* Effect.provide(AppProjectionSchema, layer)

      const upgraded = yield* Effect.promise(() =>
        open(accountProjectionDatabase(account)),
      )
      expect(upgraded.version).toBe(nativeVersion(AppProjectionSchema))
      expect(inspectAppProjection(upgraded)).toEqual(currentPhysicalInventory())
      const value = yield* Effect.promise(
        () =>
          new Promise((resolve, reject) => {
            const request = upgraded
              .transaction(DirectoryCacheTable.tableName)
              .objectStore(DirectoryCacheTable.tableName)
              .get(appProjectionV1DirectoryCache.key)
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(value).toEqual(appProjectionV1DirectoryCache)
      expect(
        Schema.decodeUnknownSync(DirectoryCacheTable.tableSchema)(value),
      ).toEqual(appProjectionV1DirectoryCache)
      const metadata = yield* Effect.promise(
        () =>
          new Promise((resolve, reject) => {
            const request = upgraded
              .transaction(ProjectionMetaTable.tableName)
              .objectStore(ProjectionMetaTable.tableName)
              .get(appProjectionV1Metadata.namespace)
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(metadata).toEqual(appProjectionV1Metadata)
      upgraded.close()
      indexedDB.deleteDatabase(name)
    }),
  )
})
