import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import type * as Scope from "effect/Scope"
import { BookmarkProjectionTable } from "../bookmarks/BookmarkProjection.ts"
import { BookmarkRow } from "../bookmarks/Bookmarks.ts"
import {
  ProgressTable,
  ProjectionMetaTable,
  ProjectionResetTable,
} from "../replication/Projection.ts"
import {
  makeProjectionDatabase,
  type ProjectionDatabase,
} from "../replication/ProjectionDatabase.ts"

/**
 * P02's row store. Kept only so the native v4 migration can recognize and
 * replace the old keyPath; it is never queried by the account projection.
 */
export const LegacyBookmarkTable = IndexedDbTable.make({
  name: "bookmark",
  schema: BookmarkRow.schema,
  keyPath: "characterId",
})

/**
 * P02's ledger shape. Kept only so the native version migration can recognize
 * the old store and clear its rows; it is never read by the P03a protocol.
 */
export const LegacyProgressTable = IndexedDbTable.make({
  name: "projection-progress",
  schema: Schema.Struct({
    namespace: Schema.String,
    entryId: Schema.String,
    appliedAt: Schema.Finite,
  }),
  keyPath: ["namespace", "entryId"],
  indexes: {
    byNamespace: "namespace",
  },
})

export const AccountProjectionVersionV2 = IndexedDbVersion.make(
  LegacyBookmarkTable,
  ProgressTable,
  ProjectionMetaTable,
)

/**
 * P03b's native version: the additive reset control store. Derived bookmark
 * content `schemaVersion` stays 2, so v2 accounts did not rebuild on v3.
 */
export const AccountProjectionVersionV3 = IndexedDbVersion.make(
  LegacyBookmarkTable,
  ProgressTable,
  ProjectionMetaTable,
  ProjectionResetTable,
)

/**
 * One unified account schema. The bookmark row store is resource-namespaced;
 * progress, meta, and reset stay account-scoped control stores.
 */
export const AccountProjectionVersion = IndexedDbVersion.make(
  BookmarkProjectionTable.definition,
  ProgressTable,
  ProjectionMetaTable,
  ProjectionResetTable,
)

/**
 * Explicit stores and indexes; declared tables do not create themselves.
 *
 * Version 1 is the P02 bookmark/progress schema. Version 2 adds the meta
 * identity store and the ledger's event/primaryKey columns (clearing the old
 * unclassifiable ledger rows). Version 3 adds the reset control store. Version 4
 * replaces the bookmark row store with the resource-namespaced key
 * `[namespace, characterId]` and `byNamespace` index; IndexedDB cannot change a
 * keyPath in place, so the old derived rows are dropped and rebuilt from the
 * retained durable journal (never from an authority-loss or unreadable journal).
 */
export const AccountProjectionSchema = IndexedDbDatabase.make(
  IndexedDbVersion.make(LegacyBookmarkTable, LegacyProgressTable),
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(LegacyBookmarkTable.tableName)
      yield* api.createObjectStore(LegacyProgressTable.tableName)
      yield* api.createIndex(LegacyProgressTable.tableName, "byNamespace")
    }),
)
  .add(AccountProjectionVersionV2, (fromApi, toApi) =>
    Effect.gen(function* () {
      yield* fromApi.from(LegacyProgressTable.tableName).clear
      yield* toApi.createObjectStore(ProjectionMetaTable.tableName)
    }),
  )
  .add(AccountProjectionVersionV3, (_fromApi, toApi) =>
    toApi.createObjectStore(ProjectionResetTable.tableName),
  )
  .add(AccountProjectionVersion, (fromApi, toApi) =>
    Effect.gen(function* () {
      yield* fromApi.deleteObjectStore(LegacyBookmarkTable.tableName)
      yield* toApi.createObjectStore(BookmarkProjectionTable.tableName)
      yield* toApi.createIndex(BookmarkProjectionTable.tableName, "byNamespace")
    }),
  )

/**
 * The one lazy account projection owner. It is constructed per account runtime
 * and opens nothing until a persistent projection needs it.
 */
export class AccountProjection extends Context.Service<
  AccountProjection,
  ProjectionDatabase<typeof AccountProjectionVersion>
>()("Replication/AccountProjection") {}

export const makeAccountProjection = (options: {
  readonly database: string
  /**
   * The native IndexedDB layer. The production composition root supplies
   * `IndexedDb.layerWindow`; Node tests supply a native fake at the same seam.
   */
  readonly indexedDb: Layer.Layer<IndexedDb.IndexedDb>
}): Effect.Effect<
  ProjectionDatabase<typeof AccountProjectionVersion>,
  never,
  Scope.Scope
> =>
  makeProjectionDatabase({
    database: options.database,
    schema: AccountProjectionSchema,
    indexedDb: options.indexedDb,
  })

export const layer = (options: {
  readonly database: string
  readonly indexedDb: Layer.Layer<IndexedDb.IndexedDb>
}): Layer.Layer<AccountProjection> =>
  Layer.effect(AccountProjection, makeAccountProjection(options))
