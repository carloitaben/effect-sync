import { IndexedDb } from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  AppProjectionSchema,
  accountProjectionDatabase,
} from "../src/app/AppDatabase.ts"
import { BookmarkProjectionTable } from "../src/bookmarks/BookmarkProjection.ts"
import { CharacterProjectionTable } from "../src/character/CharacterProjection.ts"
import { DirectoryCacheTable } from "../src/directory/Cache.ts"
import { PreferenceProjectionTable } from "../src/preferences/PreferenceProjection.ts"
import {
  ProjectionMetaTable,
  ProjectionProgressTable,
} from "../src/replication/projection/ProjectionSchema.ts"

const stores = [
  BookmarkProjectionTable.tableName,
  ProjectionProgressTable.tableName,
  ProjectionMetaTable.tableName,
  CharacterProjectionTable.tableName,
  DirectoryCacheTable.tableName,
  PreferenceProjectionTable.tableName,
]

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
      const db = yield* Effect.promise(
        () =>
          new Promise<IDBDatabase>((resolve, reject) => {
            const request = indexedDB.open(name, 1)
            request.onupgradeneeded = () => {
              for (const store of stores)
                request.result.createObjectStore(store)
            }
            request.onerror = () => reject(request.error)
            request.onsuccess = () => resolve(request.result)
          }),
      )
      const directory = db.transaction(
        DirectoryCacheTable.tableName,
        "readwrite",
      )
      directory
        .objectStore(DirectoryCacheTable.tableName)
        .put({ payload: "keep" }, "singleton")
      yield* Effect.promise(
        () =>
          new Promise<void>((resolve, reject) => {
            directory.oncomplete = () => resolve()
            directory.onerror = () => reject(directory.error)
          }),
      )
      db.close()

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
      expect(upgraded.version).toBe(2)
      expect(Array.from(upgraded.objectStoreNames).sort()).toEqual(
        [...stores].sort(),
      )
      const value = yield* Effect.promise(
        () =>
          new Promise((resolve, reject) => {
            const request = upgraded
              .transaction(DirectoryCacheTable.tableName)
              .objectStore(DirectoryCacheTable.tableName)
              .get("singleton")
            request.onsuccess = () => resolve(request.result)
            request.onerror = () => reject(request.error)
          }),
      )
      expect(value).toEqual({ payload: "keep" })
      upgraded.close()
      indexedDB.deleteDatabase(name)
    }),
  )
})
