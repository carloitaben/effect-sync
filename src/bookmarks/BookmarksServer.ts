import * as Effect from "effect/Effect"
import { EventLog } from "effect/eventlog"
import * as Layer from "effect/Layer"
import { journalOnlyHandler } from "../replication/RowProjection.ts"
import type { ReplicaServerRegistration } from "../server/ReplicaServer.ts"
import { BookmarkCompaction, BookmarkEvents, BookmarkRow } from "./Bookmarks.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"

/** Account ownership only: never query target character existence or access. */
export const bookmarksServer = (policy: {
  readonly exists: (userId: string) => Effect.Effect<boolean>
  readonly authorizeAccount: (
    publicKey: string,
    userId: string,
  ) => Effect.Effect<boolean>
}): ReplicaServerRegistration<typeof BookmarkEvents> => ({
  descriptor: BookmarksDescriptor,
  validateEntries: (userId, entries) =>
    Effect.map(
      Effect.forEach(entries, (entry) =>
        BookmarksDescriptor.validateEntry(entry, userId),
      ),
      (valid) => valid.every(Boolean),
    ),
  exists: policy.exists,
  authorizeRead: policy.authorizeAccount,
  authorizeWrite: policy.authorizeAccount,
})

const bookmarkHandlers = EventLog.group(BookmarkEvents, (handlers) =>
  handlers.handle(BookmarkRow.tag, journalOnlyHandler(BookmarkRow)),
)

export const BookmarksServerHandlers = Layer.mergeAll(
  bookmarkHandlers,
  BookmarkCompaction,
)
