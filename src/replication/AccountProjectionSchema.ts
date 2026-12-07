import {
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import { BookmarkProjectionTable } from "../bookmarks/BookmarkProjection.ts"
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
 * One control row per resource: derived content schema version, durable
 * revision for the apply/reset fence, and the minimal reset state. There is no
 * row digest, generation registry, binding token, or diagnostic ledger.
 */
export const ProjectionMetaTable = IndexedDbTable.make({
  name: "projection-meta",
  schema: Schema.Struct({
    namespace: Schema.String,
    schemaVersion: Schema.Int,
    revision: Schema.Int,
    resetEpoch: Schema.Int,
    resetPending: Schema.Boolean,
  }),
  keyPath: "namespace",
})

export type ProjectionMetaRow = Schema.Schema.Type<
  typeof ProjectionMetaTable.tableSchema
>

/** Native version 1 of the fresh replacement account database. */
export const AccountProjectionVersion = IndexedDbVersion.make(
  BookmarkProjectionTable,
  ProjectionProgressTable,
  ProjectionMetaTable,
)

/**
 * All stores and indexes are created explicitly in the initial migration.
 * IndexedDB declares nothing by itself, so every add must be mirrored here or
 * in a later additive migration.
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
    }),
)

/**
 * Physical account database for derived projections.
 *
 * Deliberately distinct from the unmerged P05/P06 `projection` database. This
 * replacement stack starts at native version 1 and never opens, upgrades,
 * downgrades, or deletes that older database. If the durable database is newer
 * than this code, the owner reports a visible reload block instead.
 */
export const accountProjectionDatabase = (account: ReplicaScope): string =>
  resolveReplicaAddress("account-projection", account).database
