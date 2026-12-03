import * as Schema from "effect/Schema"
import * as ReplicaDescriptor from "../replication/ReplicaDescriptor.ts"
import {
  BookmarkEvents,
  bookmarkStoreIdFor,
  userIdFromBookmarkStoreId,
  bookmarksJournalDatabaseFor,
} from "./Bookmarks.ts"

export const BookmarksDescriptor = ReplicaDescriptor.make({
  events: BookmarkEvents,
  store: {
    keySchema: Schema.NonEmptyString,
    make: bookmarkStoreIdFor,
    parse: userIdFromBookmarkStoreId,
    journalDatabase: bookmarksJournalDatabaseFor,
  },
})
