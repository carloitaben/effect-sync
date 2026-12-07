import {
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import { BookmarkProjectionTable } from "../bookmarks/BookmarkProjection.ts"
import { CharacterProjectionTable } from "../character/CharacterProjection.ts"
import { DirectoryCacheTable } from "../directory/Cache.ts"
import { PreferenceProjectionTable } from "../preferences/PreferenceProjection.ts"
import { resolveReplicaAddress, type ReplicaScope } from "./ReplicaPlatform.ts"

/**
 * Durable applied EventJournal entry IDs for one resource namespace. The full
 * set is retained because remote imports can arrive retroactively and out of
 * order; a maximum row id is never used as a missing-entry cursor.
 */
export const ProjectionProgressTable = IndexedDbTable.make({
  name: "projection-progress",
  schema: Schema.Struct({
    namespace: Schema.String,
    entryId: Schema.String,
  }),
  keyPath: ["namespace", "entryId"],
  indexes: { byNamespace: "namespace" },
})

export type ProjectionProgressRow = Schema.Schema.Type<
  typeof ProjectionProgressTable.tableSchema
>

/**
 * One control row per resource: derived content schema version and the durable
 * revision that alone fences apply/rebuild. There is no reset state, row
 * digest, generation registry, binding token, or diagnostic ledger.
 */
export const ProjectionMetaTable = IndexedDbTable.make({
  name: "projection-meta",
  schema: Schema.Struct({
    namespace: Schema.String,
    schemaVersion: Schema.Int,
    revision: Schema.Int,
  }),
  keyPath: "namespace",
})

export type ProjectionMetaRow = Schema.Schema.Type<
  typeof ProjectionMetaTable.tableSchema
>

/**
 * Native version 1: every current store — bookmarks, progress, meta, the
 * character/outfit journal projection, the directory cache singleton, and
 * explicit preference assignments. This is a fresh local demo, so there is one
 * initial schema with no previous version to upgrade from.
 */
export const AccountProjectionVersion = IndexedDbVersion.make(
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
export const AccountProjectionSchema = IndexedDbDatabase.make(
  AccountProjectionVersion,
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
