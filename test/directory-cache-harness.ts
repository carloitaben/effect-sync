import { IndexedDb } from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import type * as Scope from "effect/Scope"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  AppProjectionSchema as AccountProjectionSchema,
  AppProjectionVersion as AccountProjectionVersion,
} from "../src/app/AppDatabase.ts"
import { makeDirectoryCache } from "../src/directory/Cache.ts"
import {
  makeDirectoryCacheService,
  type DirectoryCacheServiceShape,
} from "../src/directory/CacheService.ts"
import type {
  DirectoryRow,
  DirectorySnapshot,
} from "../src/directory/Directory.ts"
import {
  makeAccountProjection,
  makeProjectionDatabase,
} from "../src/replication/browser/AccountProjection.ts"
import type { AccountProjection } from "../src/replication/browser/AccountProjection.ts"

export const indexedDbLayer = (factory: IDBFactory) =>
  Layer.succeed(
    IndexedDb.IndexedDb,
    IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
  )

export const fakeIndexedDb = indexedDbLayer(indexedDB)

let counter = 0
export const uniqueDatabase = (label: string) =>
  `bounded-c2-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

export const snapshotOf = (
  userId: string,
  ...rows: ReadonlyArray<DirectoryRow>
): DirectorySnapshot => ({ _tag: "Snapshot", userId, rows })

/** Real native cache repository over fake IndexedDB, scoped to the caller. */
export const makeTestCache = (options?: {
  readonly userId?: string
  readonly database?: string
  readonly indexedDb?: Layer.Layer<IndexedDb.IndexedDb>
}): Effect.Effect<
  {
    readonly userId: string
    readonly database: string
    readonly cache: DirectoryCacheServiceShape
    readonly owner: AccountProjection<typeof AccountProjectionVersion>
  },
  never,
  Scope.Scope
> =>
  Effect.gen(function* () {
    const userId = options?.userId ?? "alice"
    const database = options?.database ?? uniqueDatabase("cache")
    const owner = yield* makeAccountProjection({
      database,
      schema: AccountProjectionSchema,
      indexedDb: options?.indexedDb ?? fakeIndexedDb,
    })
    const cache = yield* makeDirectoryCacheService(
      makeDirectoryCache(makeProjectionDatabase(owner), { userId }),
    )
    return { userId, database, cache, owner }
  })
