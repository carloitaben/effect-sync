import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as Definition from "../replication/Definition.ts"
import * as Model from "../replication/Model.ts"
import * as Mutation from "../replication/Mutation.ts"
import { ProjectionReadError } from "../replication/projection/ProjectionReadError.ts"
import * as Query from "../replication/Query.ts"
import { prefixedStore } from "../replication/ReplicaDescriptor.ts"

/** One account's bookmark for a character. Character access is intentionally irrelevant. */
export const Bookmark = Schema.Struct({
  characterId: Schema.NonEmptyString,
  createdAt: Schema.Date,
})
export type Bookmark = typeof Bookmark.Type

const BookmarkModel = Model.make("Bookmark", {
  version: 1,
  key: Bookmark.fields.characterId,
  schema: Bookmark,
})

export const BookmarkRow = EventRow.make("BookmarkRow.v1", {
  key: "characterId",
  schema: BookmarkModel.schema,
})

export const WriteBookmark = Mutation.make(BookmarkRow.tag, {
  version: 1,
  event: BookmarkRow,
})

export const ReadBookmarks = Query.make("ReadBookmarks", {
  success: Schema.ReadonlyMap(Schema.String, BookmarkModel.schema),
  error: ProjectionReadError,
})

export const BookmarksDefinition = Definition.make({
  version: 1,
  models: [BookmarkModel],
  mutations: [WriteBookmark],
  queries: [ReadBookmarks],
})

export const BookmarkEvents = WriteBookmark.eventGroup
export const BookmarkCompaction = EventRow.compaction(
  BookmarkEvents,
  BookmarkRow,
)

/** One private journal per account. */
export const BookmarkStore = prefixedStore("bookmarks")
export const {
  make: bookmarkStoreIdFor,
  parse: userIdFromBookmarkStoreId,
  journalDatabase: bookmarksJournalDatabaseFor,
} = BookmarkStore
