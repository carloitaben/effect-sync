import * as Context from "effect/Context"
import { eventRowProjection } from "../replication/EventRowProjection.ts"
import {
  namespacedTable,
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

/**
 * Component names and versions are storage identities. They are unchanged from
 * the hand-written domain; only the mechanical EventRow adapter is shared.
 */
export const BookmarkProjectionDomain = eventRowProjection<
  typeof AccountProjectionVersion
>()({
  table: BookmarkProjectionTable,
  row: BookmarkRow,
  schemaVersion: 2,
  digest: (row) => [row.characterId, row.createdAt.getTime()],
})

/**
 * Implementation service supplied to the query/mutation handlers by layer
 * convention. It is not type-enforced privacy: it is present in the replica's
 * returned context. A formal query-only seam remains a later concern.
 */
export class MaterializedBookmarks extends Context.Service<
  MaterializedBookmarks,
  ProjectionService<Bookmark>
>()("Bookmarks/Projection/Materialized") {}
