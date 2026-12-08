import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import { replayAll } from "../replication/JournalReplay.ts"
import * as BookmarkHandlers from "./BookmarkHandlers.ts"
import { BookmarkProjection } from "./BookmarkProjection.ts"
import { BookmarkCompaction, BookmarksDefinition } from "./Bookmarks.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"

/**
 * Explicit in-memory adapter. It runs the native EventRow handlers against
 * `RowProjection` and needs no IndexedDB; tests and the cold oracle use it, and
 * it is never selected as an automatic fallback.
 */
export const layerMemory = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.layer(
    BrowserReplica.accountResource(layerOwner, {
      name: "bookmarks",
      resource: BookmarksDescriptor.resource,
      compaction: BookmarkCompaction,
    }),
    {
      name: "bookmarks",
      definition: BookmarksDefinition,
      handlers: BookmarkHandlers.layerMemory.pipe(
        Layer.provideMerge(BookmarkHandlers.projectionLayer),
      ),
      changes: Effect.map(BookmarkHandlers.Projection, (projection) =>
        projection.changes.pipe(Stream.map(() => undefined)),
      ),
      replay: replayAll,
    },
  )

/**
 * Persistent bookmark vertical. The native handlers are journal-only and the
 * durable projection is materialized post-commit and on every read. The
 * account owner and checked projection database are supplied once by the
 * account composition root and shared with every other vertical.
 */
export const layer = BrowserReplica.persistent(BookmarksDefinition, {
  name: "bookmarks",
  descriptor: BookmarksDescriptor,
  projection: BookmarkProjection,
  handlers: BookmarkHandlers.layer,
  compaction: BookmarkCompaction,
})
