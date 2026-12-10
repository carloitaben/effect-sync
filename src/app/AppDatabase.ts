import { IndexedDbDatabase, IndexedDbVersion } from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import { BookmarkProjectionTable } from "../bookmarks/BookmarkProjection.ts"
import { CharacterProjectionTable } from "../character/CharacterProjection.ts"
import { DirectoryCacheTable } from "../directory/Cache.ts"
import { PreferenceProjectionTable } from "../preferences/PreferenceProjection.ts"
import {
  ProjectionMetaTable,
  ProjectionProgressTable,
} from "../replication/projection/ProjectionSchema.ts"
import {
  resolveReplicaAddress,
  type ReplicaScope,
} from "../replication/ReplicaPlatform.ts"

/**
 * Native version 1: every application store — bookmarks, progress, meta, the
 * character/outfit journal projection, the directory cache singleton, and
 * explicit preference assignments. This is a fresh local demo, so there is one
 * initial schema with no previous version to upgrade from.
 */
export const AppProjectionVersion = IndexedDbVersion.make(
  BookmarkProjectionTable,
  ProjectionProgressTable,
  ProjectionMetaTable,
  CharacterProjectionTable,
  DirectoryCacheTable,
  PreferenceProjectionTable,
)

/**
 * All stores and indexes are created explicitly in the initial migration.
 * IndexedDB declares nothing by itself, so every table must be mirrored here.
 * A derived database left over from an older local schema is not migrated,
 * upgraded, or auto-cleared: a developer deletes it manually and the fresh
 * schema recreates the stores on the next open (see `PLAN.md`).
 */
export const AppProjectionSchema = IndexedDbDatabase.make(
  AppProjectionVersion,
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(BookmarkProjectionTable.tableName)
      yield* api.createIndex(BookmarkProjectionTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionProgressTable.tableName)
      yield* api.createIndex(ProjectionProgressTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionMetaTable.tableName)
      yield* api.createObjectStore(CharacterProjectionTable.tableName)
      yield* api.createIndex(CharacterProjectionTable.tableName, "byNamespace")
      yield* api.createObjectStore(DirectoryCacheTable.tableName)
      yield* api.createObjectStore(PreferenceProjectionTable.tableName)
      yield* api.createIndex(PreferenceProjectionTable.tableName, "byNamespace")
    }),
)

/**
 * Physical account database for derived projections.
 *
 * Deliberately distinct from the unmerged P05/P06 `projection` database, which
 * this stack never opens, upgrades, downgrades, or deletes. If the durable
 * database is newer than this code, the owner reports a visible reload block
 * instead of deleting or downgrading it.
 */
export const accountProjectionDatabase = (account: ReplicaScope): string =>
  resolveReplicaAddress("account-projection", account).database
