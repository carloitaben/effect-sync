import {
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import { BookmarkProjectionTable } from "../bookmarks/BookmarkProjection.ts"
import { CharacterProjectionTable } from "../character/CharacterProjection.ts"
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

/** Native version 1: the bookmark projection and its control tables. */
const AccountProjectionVersion1 = IndexedDbVersion.make(
  BookmarkProjectionTable,
  ProjectionProgressTable,
  ProjectionMetaTable,
)

/** Native version 2: the character/outfit journal projection, additive only. */
export const AccountProjectionVersion = IndexedDbVersion.make(
  BookmarkProjectionTable,
  ProjectionProgressTable,
  ProjectionMetaTable,
  CharacterProjectionTable,
)

/**
 * All stores and indexes are created explicitly in the initial migration; the
 * character resource is added by the only native migration. IndexedDB declares
 * nothing by itself, so every table must be mirrored here or in a later
 * additive migration. Existing bookmark rows, progress, and meta survive the
 * upgrade untouched; no object store is wiped or transformed.
 */
export const AccountProjectionSchema = IndexedDbDatabase.make(
  AccountProjectionVersion1,
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(BookmarkProjectionTable.tableName)
      yield* api.createIndex(BookmarkProjectionTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionProgressTable.tableName)
      yield* api.createIndex(ProjectionProgressTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionMetaTable.tableName)
    }),
).add(AccountProjectionVersion, (_from, toApi) =>
  Effect.gen(function* () {
    yield* toApi.createObjectStore(CharacterProjectionTable.tableName)
    yield* toApi.createIndex(CharacterProjectionTable.tableName, "byNamespace")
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
