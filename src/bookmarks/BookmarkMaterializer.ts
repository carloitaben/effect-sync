import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventRow } from "effect/eventlog"
import type { EventJournal } from "effect/eventlog"
import * as Schema from "effect/Schema"
import type { AccountProjection } from "../replication/AccountProjection.ts"
import type { AccountProjectionVersion } from "../replication/AccountProjectionSchema.ts"
import {
  ProjectionError,
  makeProjectionMaterializer,
  type ProjectionBindingError,
  type ProjectionDomain,
  type ProjectionMaterializer,
  type ProjectionRowOp,
} from "../replication/ProjectionMaterializer.ts"
import {
  BookmarkProjectionTable,
  type BookmarkProjectionRow,
} from "./BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "./Bookmarks.ts"

const decodePayload = Schema.decodeUnknownEffect(
  SchemaBinary.toCodec(BookmarkRow.payload),
)

const decode = (payload: Uint8Array) =>
  decodePayload(payload).pipe(
    Effect.mapError(
      (cause) => new ProjectionError({ operation: "prepare", cause }),
    ),
  )

type BookmarkDomain = ProjectionDomain<BookmarkProjectionRow>

/**
 * Native EventRow adapter for the bookmark resource. It reuses the existing
 * `BookmarkRow` set/patch/remove schema and Date decoding, and adds only the
 * bound resource namespace to materialized rows. A patch never creates a row.
 */
export const BookmarkProjectionDomain: BookmarkDomain = {
  schemaVersion: 1,
  table: BookmarkProjectionTable.tableName,
  isRelevant: (entry) => entry.event === BookmarkRow.tag,
  keyOf: (row) => row.characterId,
  prepare: ({ storeId, entry, conflicts }) =>
    Effect.gen(function* () {
      // Decode before the native handler so malformed payloads stay typed
      // projection failures instead of defects.
      const payload = yield* decode(entry.payload)
      const decodedConflicts = yield* Effect.forEach(conflicts, (conflict) =>
        Effect.map(decode(conflict.payload), (payload) => ({
          entry: conflict,
          payload,
        })),
      )
      const ops: Array<ProjectionRowOp<BookmarkProjectionRow>> = []
      yield* EventRow.handler(BookmarkRow, {
        set: (row) =>
          Effect.sync(() => {
            ops.push({
              _tag: "set",
              row: { namespace: String(storeId), ...row },
            })
          }),
        patch: (key, fields) =>
          Effect.sync(() => {
            ops.push({ _tag: "patch", key, fields })
          }),
        remove: (key) =>
          Effect.sync(() => {
            ops.push({ _tag: "remove", key })
          }),
      })({
        storeId,
        entry,
        // The handler re-decodes the stored entry itself; these pre-decoded
        // values only carry its typed view of the validated payload and
        // full-journal conflicts.
        payload,
        conflicts: decodedConflicts,
      })
      return ops
    }),
  readRows: (qb, namespace) =>
    qb
      .from(BookmarkProjectionTable.tableName)
      .select("byNamespace")
      .equals(namespace)
      .pipe(
        Effect.mapError(
          (cause) => new ProjectionError({ operation: "read", cause }),
        ),
      ),
  readRow: (qb, namespace, key) =>
    qb
      .from(BookmarkProjectionTable.tableName)
      .select()
      .equals([namespace, key])
      .pipe(
        Effect.mapBoth({
          onSuccess: (rows) => rows[0],
          onFailure: (cause) =>
            new ProjectionError({ operation: "read", cause }),
        }),
      ),
  clearRows: (qb, namespace) =>
    qb
      .from(BookmarkProjectionTable.tableName)
      .delete("byNamespace")
      .equals(namespace)
      .pipe(
        Effect.mapError(
          (cause) => new ProjectionError({ operation: "rebuild", cause }),
        ),
      ),
  writeRows: (qb, namespace, changes) =>
    Effect.forEach(
      changes,
      (change) =>
        change._tag === "upsert"
          ? qb.from(BookmarkProjectionTable.tableName).upsert(change.row)
          : qb
              .from(BookmarkProjectionTable.tableName)
              .delete()
              .equals([namespace, change.key]),
      { discard: true },
    ).pipe(
      Effect.mapError(
        (cause) => new ProjectionError({ operation: "apply", cause }),
      ),
    ),
}

/** The bookmark vertical on top of the account-scoped materialization seam. */
export const makeBookmarkProjection = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof AccountProjectionVersion>
  readonly journal: EventJournal.EventJournal["Service"]
}): Effect.Effect<
  ProjectionMaterializer<BookmarkProjectionRow>,
  ProjectionBindingError
> =>
  makeProjectionMaterializer({
    owner: options.owner,
    journal: options.journal,
    storeId: BookmarkStore.make(options.account),
    binding: { parse: BookmarkStore.parse, resourceKey: options.account },
    domain: BookmarkProjectionDomain,
  })
