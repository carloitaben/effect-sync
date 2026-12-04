import * as ReplicaDescriptor from "../replication/ReplicaDescriptor.ts"
import { BookmarkEvents, BookmarkStore } from "./Bookmarks.ts"

export const BookmarksDescriptor = ReplicaDescriptor.make({
  events: BookmarkEvents,
  store: BookmarkStore,
})
