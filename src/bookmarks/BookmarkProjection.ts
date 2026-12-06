import {
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import { ProgressTable, ProjectionError } from "../replication/Projection.ts"
import type {
  ProjectionDomain,
  ProjectionService,
} from "../replication/Projection.ts"
import { BookmarkRow, type Bookmark } from "./Bookmarks.ts"

/** Materialized bookmark row store. Reuses the EventRow schema and key field. */
export const BookmarkProjectionTable = IndexedDbTable.make({
  name: "bookmark",
  schema: BookmarkRow.schema,
  keyPath: "characterId",
})

export const BookmarkProjectionVersion = IndexedDbVersion.make(
  BookmarkProjectionTable,
  ProgressTable,
)

/** Explicit stores and indexes; declared tables do not create themselves. */
export const BookmarkProjectionSchema = IndexedDbDatabase.make(
  BookmarkProjectionVersion,
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(BookmarkProjectionTable.tableName)
      yield* api.createObjectStore(ProgressTable.tableName)
      yield* api.createIndex(ProgressTable.tableName, "byNamespace")
    }),
)

/**
 * Implementation service supplied to the experimental query/mutation handlers
 * by layer convention. It is not type-enforced privacy: it is present in the
 * replica's returned context. A formal query-only seam is a P04 concern.
 */
export class MaterializedBookmarks extends Context.Service<
  MaterializedBookmarks,
  ProjectionService<Bookmark>
>()("Bookmarks/Projection/Materialized") {}

type BookmarkOp = Schema.Schema.Type<typeof BookmarkRow.payload>

const decodePayload = (
  payload: Uint8Array,
): Effect.Effect<BookmarkOp, Schema.SchemaError> =>
  Schema.decodeUnknownEffect(SchemaBinary.toCodec(BookmarkRow.payload))(payload)

const withPayloadError = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.mapError(
    effect,
    (cause) => new ProjectionError({ operation: "apply", cause }),
  )

/**
 * Bookmark half of the generic seam. `prepare` decodes and applies native
 * EventRow conflict resolution outside the transaction; `write` performs only
 * IndexedDB operations inside it.
 */
export const BookmarkProjectionDomain: ProjectionDomain<
  typeof BookmarkProjectionVersion,
  Bookmark,
  ReadonlyArray<BookmarkOp>
> = {
  schema: BookmarkProjectionSchema,
  tables: [BookmarkProjectionTable.tableName],
  isRelevant: (entry) => entry.event === BookmarkRow.tag,
  prepare: ({ storeId, entry, conflicts }) =>
    Effect.gen(function* () {
      const payload = yield* decodePayload(entry.payload).pipe(withPayloadError)
      const decodedConflicts = yield* Effect.forEach(conflicts, (conflict) =>
        decodePayload(conflict.payload).pipe(
          Effect.map((payload) => ({ entry: conflict, payload })),
          withPayloadError,
        ),
      )
      const resolved: Array<BookmarkOp> = []
      yield* EventRow.handler(BookmarkRow, {
        // `handler` calls at most one callback with the conflict-resolved op.
        set: (row) =>
          Effect.sync(() => {
            resolved.push({ _tag: "set", row })
          }),
        patch: (key, fields) =>
          Effect.sync(() => {
            resolved.push({ _tag: "patch", key, fields })
          }),
        remove: (key) =>
          Effect.sync(() => {
            resolved.push({ _tag: "remove", key })
          }),
      })({ storeId, entry, payload, conflicts: decodedConflicts })
      return resolved
    }),
  write: ({ qb, prepared }) =>
    Effect.gen(function* () {
      for (const op of prepared) {
        switch (op._tag) {
          case "set":
            yield* qb.from(BookmarkProjectionTable.tableName).upsert(op.row)
            break
          case "patch": {
            // Native patch semantics: update an existing row, ignore a missing one.
            const rows = yield* qb
              .from(BookmarkProjectionTable.tableName)
              .select()
              .equals(op.key)
            const existing = rows[0]
            if (existing === undefined) break
            yield* qb
              .from(BookmarkProjectionTable.tableName)
              .upsert({ ...existing, ...op.fields })
            break
          }
          case "remove":
            yield* qb
              .from(BookmarkProjectionTable.tableName)
              .delete()
              .equals(op.key)
            break
        }
      }
    }).pipe(Effect.orDie),
  read: (qb) =>
    qb
      .from(BookmarkProjectionTable.tableName)
      .select()
      .pipe(
        Effect.mapError(
          (cause) => new ProjectionError({ operation: "read", cause }),
        ),
      ),
  reactivityKeys: (entries) => ({
    [BookmarkProjectionTable.tableName]: entries.map(
      (entry) => entry.primaryKey,
    ),
  }),
}
