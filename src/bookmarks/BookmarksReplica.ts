import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import { replayAll, replayNothing } from "../replication/JournalReplay.ts"
import * as Mutation from "../replication/Mutation.ts"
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

/** The account/runtime binding did not provide its projection owner. */
class BookmarksProjectionUnavailable extends Data.TaggedError(
  "BookmarksProjectionUnavailable",
)<{}> {
  override readonly message =
    "persistent bookmarks require the account projection owner from the account runtime"
}

const persistentRuntime = Layer.effect(
  BookmarksRuntime.BookmarkProjectionRuntime,
  Effect.gen(function* () {
    const bound = yield* BrowserReplica.BoundOwner
    const projection = bound.account.projection
    if (projection === undefined)
      return yield* new BookmarksProjectionUnavailable()
    return yield* BookmarksRuntime.make({
      account: bound.account.userId,
      owner: projection,
      platform: bound.account.platform,
    })
  }),
)

/**
 * Resource locals for the persistent vertical. `afterApply` stays a no-op: it
 * runs inside the EventLog handler, before the journal commit. `afterWrite`
 * runs after the native durable commit and awaits materialization. The
 * materializer is supplied here so both the config handler and the query see
 * the same instance.
 */
const persistentLocals = persistentRuntime.pipe(
  Layer.flatMap((context) => {
    const runtime = Context.get(
      context,
      BookmarksRuntime.BookmarkProjectionRuntime,
    )
    return Layer.merge(
      Layer.succeedContext(context),
      Mutation.clientLifecycleLayer({
        afterApply: () => Effect.void,
        afterWrite: () => runtime.afterWrite,
      }),
    )
  }),
)

/**
 * Persistent bookmark replica. The native handlers are journal-only and the
 * durable projection is materialized post-commit and on every read. The
 * account projection owner and physical database come from the account runtime.
 */
export const layer = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.layer(BrowserReplica.accountResource(layerOwner, resource), {
    name: resource.name,
    definition: BookmarksDefinition,
    locals: persistentLocals,
    handlers: BookmarkHandlers.persistentLayer,
    changes: BookmarkHandlers.persistentChanges,
    // Rows are derived from the durable journal into the account projection,
    // so a cold start never replays structured entries into memory.
    replay: replayNothing,
  })
