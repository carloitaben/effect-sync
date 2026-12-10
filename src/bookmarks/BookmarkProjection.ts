import { IndexedDbTable } from "@effect/platform-browser"
import * as Schema from "effect/Schema"
import * as Projection from "../replication/projection/Projection.ts"
import { Bookmark, BookmarkRow } from "./Bookmarks.ts"

/**
 * Materialized bookmark rows for the account projection database.
 *
 * The existing `Bookmark` Model/EventRow schema stays unchanged. This table
 * adds only the bound resource namespace and stores one row per
 * `[namespace, characterId]`, with a `byNamespace` index so reads and rebuilds
 * stay inside one resource's rows in a shared physical table.
 */
export const BookmarkProjectionTable = IndexedDbTable.make({
  name: "bookmark-resource",
  schema: Schema.Struct({
    namespace: Schema.String,
    ...Bookmark.fields,
  }),
  keyPath: ["namespace", "characterId"],
  indexes: { byNamespace: "namespace" },
})

export type BookmarkProjectionRow = Schema.Schema.Type<
  typeof BookmarkProjectionTable.tableSchema
>

/**
 * The native version this resource materializes into: its own table plus the
 * shared projection control tables. The application composes the physical
 * database from these tables; the domain never imports that composition.
 */
export const BookmarkProjectionVersion = Projection.version(
  BookmarkProjectionTable,
)

/**
 * The settled bookmark projection: native EventRow decoding, conflict
 * resolution, namespaced rows, and the apply-first consumption surface. The
 * persistent replica provides its service; handlers only use that surface.
 */
export const BookmarkProjection = Projection.eventRow(BookmarkRow, {
  version: BookmarkProjectionVersion,
  table: BookmarkProjectionTable,
  schemaVersion: 1,
})
