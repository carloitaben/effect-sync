import { journalOnlyHandler } from "../replication/projection/MemoryProjection.ts"
import { BookmarkRow, WriteBookmark } from "./Bookmarks.ts"

export const BookmarksServerHandlers = WriteBookmark.toLayer(
  journalOnlyHandler(BookmarkRow),
)
