import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import {
  digestRows,
  namespacedTable,
  ProjectionError,
  type ProjectionDomain,
  type ProjectionService,
} from "../replication/Projection.ts"
import type { AccountProjectionVersion } from "../sync/AccountProjection.ts"
import { BookmarkRow, type Bookmark } from "./Bookmarks.ts"

/**
 * Materialized bookmark rows, namespaced per bound resource. The wrapper reuses
 * the EventRow schema and key field and adds only the resource namespace; two
 * independently synchronized bookmark resources can share this physical table
 * without deleting or serving each other's rows.
 */
export const BookmarkProjectionTable = namespacedTable({
  name: "bookmark-resource",
  schema: BookmarkRow.schema,
  key: "characterId",
})

/** Derived row/ledger generation described by this module. */
const BookmarkProjectionSchemaVersion = 2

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
 * IndexedDB operations inside it. `BookmarkCompaction` is a native EventRow
 * compactor, so only drop-only retained history is supported. Every row
 * operation is scoped to the bound resource namespace, never the whole table.
 */
export const BookmarkProjectionDomain: ProjectionDomain<
  typeof AccountProjectionVersion,
  Bookmark,
  ReadonlyArray<BookmarkOp>
> = {
  schemaVersion: BookmarkProjectionSchemaVersion,
  stores: [BookmarkProjectionTable],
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
  write: ({ qb, storeId, prepared }) =>
    Effect.gen(function* () {
      for (const op of prepared) {
        switch (op._tag) {
          case "set":
            yield* BookmarkProjectionTable.write(qb, storeId, op.row)
            break
          case "patch": {
            // Native patch semantics: update an existing row, ignore a missing one.
            const existing = yield* BookmarkProjectionTable.lookup(
              qb,
              storeId,
              op.key,
            )
            if (existing === undefined) break
            yield* BookmarkProjectionTable.write(qb, storeId, {
              ...existing,
              ...op.fields,
            })
            break
          }
          case "remove":
            yield* BookmarkProjectionTable.remove(qb, storeId, op.key)
            break
        }
      }
    }).pipe(Effect.orDie),
  read: (qb, storeId) => BookmarkProjectionTable.read(qb, storeId),
  integrity: (qb, storeId) =>
    BookmarkProjectionTable.read(qb, storeId).pipe(
      Effect.mapBoth({
        onSuccess: (rows) => ({
          rowCount: rows.length,
          rowDigest: digestRows(
            rows.map(
              (row) => [row.characterId, row.createdAt.getTime()] as const,
            ),
          ),
        }),
        onFailure: (cause) =>
          new ProjectionError({ operation: "integrity", cause }),
      }),
    ),
  reactivityKeys: (entries) => ({
    [BookmarkProjectionTable.tableName]: entries.map(
      (entry) => entry.primaryKey,
    ),
  }),
}
