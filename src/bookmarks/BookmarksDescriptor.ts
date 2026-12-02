import * as Schema from "effect/Schema"
import { makeReplicaDescriptor } from "../replication/ReplicaDescriptor.ts"
import {
  BookmarkEvents,
  bookmarkStoreIdFor,
  userIdFromBookmarkStoreId,
  bookmarksJournalDatabaseFor,
} from "./Bookmarks.ts"

export const BookmarksDescriptor = makeReplicaDescriptor({
  events: BookmarkEvents,
  store: {
    keySchema: Schema.NonEmptyString,
    make: bookmarkStoreIdFor,
    parse: userIdFromBookmarkStoreId,
    journalDatabase: bookmarksJournalDatabaseFor,
  },
})
