import * as Mutation from "../replication/Mutation.ts"
import { BookmarkRow, WriteBookmark } from "./Bookmarks.ts"

export const BookmarksServerHandlers = WriteBookmark.toLayer(
  Mutation.journalOnlyHandler(BookmarkRow),
)
