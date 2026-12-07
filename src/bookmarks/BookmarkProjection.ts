import { IndexedDbTable } from "@effect/platform-browser"
import * as Schema from "effect/Schema"
import { Bookmark } from "./Bookmarks.ts"

/**
 * Materialized bookmark rows for the account projection database.
 *
 * The existing `Bookmark` Model/EventRow schema stays unchanged. This table
 * adds only the bound resource namespace and stores one row per
 * `[namespace, characterId]`, with a `byNamespace` index so reads, rebuilds,
 * and resets can stay inside one resource's rows in a shared physical table.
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
