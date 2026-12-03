import { journalOnlyHandler } from "../replication/RowProjection.ts"
import { BookmarkRow, WriteBookmark } from "./Bookmarks.ts"

export const BookmarksServerHandlers = WriteBookmark.toLayer(
  journalOnlyHandler(BookmarkRow),
)
