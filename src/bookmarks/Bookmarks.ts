import {
  EventGroup,
  EventLog,
  EventLogMessage,
  EventRow,
} from "effect/eventlog"
import * as Schema from "effect/Schema"

/** One account's bookmark for a character. Character access is intentionally irrelevant. */
export const Bookmark = Schema.Struct({
  characterId: Schema.NonEmptyString,
  createdAt: Schema.Date,
})
export type Bookmark = typeof Bookmark.Type

export const BookmarkRow = EventRow.make("BookmarkRow.v1", {
  key: "characterId",
  schema: Bookmark,
})

export const BookmarkEvents = EventGroup.empty.add(BookmarkRow)
export const BookmarkLog = EventLog.schema(BookmarkEvents)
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
