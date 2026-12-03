import { EventLogMessage, EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as Definition from "../replication/Definition.ts"
import * as Model from "../replication/Model.ts"
import * as Mutation from "../replication/Mutation.ts"
import * as Query from "../replication/Query.ts"

/** One account's bookmark for a character. Character access is intentionally irrelevant. */
export const Bookmark = Schema.Struct({
  characterId: Schema.NonEmptyString,
  createdAt: Schema.Date,
})
export type Bookmark = typeof Bookmark.Type

const bookmarkKey = "characterId"

const BookmarkModel = Model.make("Bookmark", {
  version: 1,
  key: Bookmark.fields[bookmarkKey],
  schema: Bookmark,
})

export const BookmarkRow = EventRow.make("BookmarkRow.v1", {
  key: bookmarkKey,
  schema: BookmarkModel.schema,
})

export const WriteBookmark = Mutation.make(BookmarkRow.tag, {
  version: 1,
  event: BookmarkRow,
})

export const ReadBookmarks = Query.make("ReadBookmarks", {
  success: Schema.ReadonlyMap(Schema.String, BookmarkModel.schema),
})

export const BookmarksDefinition = Definition.make({
  version: 1,
  models: [BookmarkModel],
  mutations: [WriteBookmark],
  queries: [ReadBookmarks],
})

export const BookmarkEvents = WriteBookmark.eventGroup
export const BookmarkLog = Definition.eventLogSchema(BookmarksDefinition)
export const BookmarkCompaction = EventRow.compaction(
  BookmarkEvents,
  BookmarkRow,
)

/** One private journal per account. */
export const bookmarkStoreIdFor = (userId: string) =>
  EventLogMessage.StoreId.make(`bookmarks:${userId}`)

const BookmarkStoreId = Schema.TemplateLiteralParser([
  "bookmarks:",
  Schema.NonEmptyString,
])

export const userIdFromBookmarkStoreId = (
  storeId: string,
): string | undefined => {
  const result = Schema.decodeUnknownOption(BookmarkStoreId)(storeId)
  return result._tag === "Some" ? result.value[1] : undefined
}

export const bookmarksJournalDatabaseFor = (userId: string) =>
  `bookmarks-journal:${userId}`
