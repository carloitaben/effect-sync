import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import { replayAll } from "../replication/JournalReplay.ts"
import * as BookmarkHandlers from "./BookmarkHandlers.ts"
import { BookmarkCompaction, BookmarksDefinition } from "./Bookmarks.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"
import * as BookmarksRuntime from "./BookmarksRuntime.ts"

const resource = {
  name: "bookmarks",
  resource: BookmarksDescriptor.resource,
  compaction: BookmarkCompaction,
}

/**
 * Explicit in-memory adapter. It runs the native EventRow handlers against
 * `RowProjection` and needs no IndexedDB; tests and the cold oracle use it, and
 * it is never selected as an automatic fallback.
 */
export const layerMemory = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.layer(BrowserReplica.accountResource(layerOwner, resource), {
    name: resource.name,
    definition: BookmarksDefinition,
    handlers: BookmarkHandlers.layer.pipe(
      Layer.provideMerge(BookmarkHandlers.projectionLayer),
    ),
    changes: Effect.map(BookmarkHandlers.Projection, (projection) =>
      projection.changes.pipe(Stream.map(() => undefined)),
    ),
    replay: replayAll,
  })

/**
 * Persistent bookmark replica. The native handlers are journal-only and the
 * durable projection is materialized post-commit and on every read. The
 * account projection owner and physical database come from the account runtime.
 */
export const layer = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.persistent(
    BrowserReplica.accountResource(layerOwner, resource),
    {
      name: resource.name,
      definition: BookmarksDefinition,
      runtime: {
        service: BookmarksRuntime.BookmarkProjectionRuntime,
        make: BookmarksRuntime.make,
      },
      handlers: BookmarkHandlers.persistentLayer,
      locals: Layer.empty,
    },
  )
