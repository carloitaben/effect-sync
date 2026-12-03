import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as BookmarkHandlers from "./BookmarkHandlers.ts"
import { BookmarkCompaction, BookmarksDefinition } from "./Bookmarks.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"

const resource = {
  name: "bookmarks",
  resource: BookmarksDescriptor.resource,
  compaction: BookmarkCompaction,
}

export const layer = <E, R>(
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
  })
