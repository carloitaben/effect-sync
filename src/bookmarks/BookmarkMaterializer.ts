import * as Effect from "effect/Effect"
import type { EventJournal } from "effect/eventlog"
import type { AccountProjection } from "../replication/browser/AccountProjection.ts"
import * as Projection from "../replication/projection/Projection.ts"
import {
  makeProjectionMaterializer,
  type ProjectionBindingError,
  type ProjectionMaterializer,
} from "../replication/projection/ProjectionMaterializer.ts"
import { ProjectionControls } from "../replication/projection/ProjectionSchema.ts"
import {
  BookmarkProjectionTable,
  BookmarkProjectionVersion,
  type BookmarkProjectionRow,
} from "./BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "./Bookmarks.ts"

/**
 * Native EventRow projection for the bookmark resource. The generic factory
 * owns payload/conflict decoding, the native handler, and namespaced rows; this
 * vertical supplies only the unchanged `BookmarkRow.v1` schema and its explicit
 * table declaration.
 */
export const BookmarkProjectionDomain = Projection.eventRow(BookmarkRow, {
  version: BookmarkProjectionVersion,
  table: BookmarkProjectionTable,
  schemaVersion: 1,
})

/** The bookmark vertical on top of the account-scoped materialization seam. */
export const makeBookmarkProjection = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof BookmarkProjectionVersion>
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
    controls: ProjectionControls,
    domain: BookmarkProjectionDomain,
  })
