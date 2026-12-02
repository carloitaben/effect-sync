import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventLog, EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import { make as makeDefinition } from "../replication/ReplicaDefinition.ts"
import type { ReplicaDefinitionRuntime } from "../replication/ReplicaDefinition.ts"
import * as RowProjection from "../replication/RowProjection.ts"
import { BookmarkCompaction, BookmarkRow, type Bookmark } from "./Bookmarks.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"

class BookmarksReplicaError extends Schema.TaggedError<
  BookmarksReplicaError,
  { readonly brand: unique symbol }
>()("BookmarksReplicaError", {
  operation: Schema.Literals(["open", "write"]),
  message: Schema.String,
  cause: Schema.Unknown,
}) {}

const mapError = <A, E, R>(
  operation: BookmarksReplicaError["operation"],
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, BookmarksReplicaError, R> =>
  effect.pipe(
    Effect.mapError(
      (error) =>
        new BookmarksReplicaError({
          operation,
          message: error instanceof Error ? error.message : String(error),
          cause: error,
        }),
    ),
  )

export interface BookmarksService {
  readonly get: (characterId: string) => Effect.Effect<Bookmark | undefined>
  readonly all: Effect.Effect<ReadonlyArray<Bookmark>>
  readonly changes: Stream.Stream<ReadonlyArray<Bookmark>>
  readonly set: (
    bookmark: Bookmark,
  ) => Effect.Effect<void, BookmarksReplicaError>
  readonly remove: (
    characterId: string,
  ) => Effect.Effect<void, BookmarksReplicaError>
}

export class Bookmarks extends Context.Service<Bookmarks, BookmarksService>()(
  "Bookmarks/Service",
) {}

class Projection extends Context.Service<
  Projection,
  Effect.Success<
    ReturnType<typeof RowProjection.makeMapProjection<Bookmark, string>>
  >
>()("Bookmarks/Projection") {}

const projectionLayer = Layer.effect(
  Projection,
  RowProjection.makeMapProjection<Bookmark, string>(
    (bookmark) => bookmark.characterId,
  ),
)

const serviceLayer = Layer.effect(
  Bookmarks,
  Effect.gen(function* () {
    const projection = yield* Projection
    const client = yield* EventLog.makeClient(
      EventLog.schema(BookmarksDescriptor.events),
    )
    return {
      get: projection.get,
      all: projection.all,
      changes: projection.changes,
      set: (bookmark: Bookmark) =>
        mapError("write", client(BookmarkRow.set(bookmark))),
      remove: (characterId: string) =>
        mapError("write", client(BookmarkRow.remove(characterId))),
    } satisfies BookmarksService
  }),
)

const handlerLayer = (runtime: ReplicaDefinitionRuntime) =>
  Layer.unwrap(
    Effect.map(Projection, (projection) =>
      EventLog.group(BookmarksDescriptor.events, (handlers) =>
        handlers.handle("BookmarkRow.v1", (options) =>
          runtime.handle(
            options.entry,
            EventRow.handler(BookmarkRow, {
              set: projection.set,
              patch: projection.patch,
              remove: projection.remove,
            })(options),
          ),
        ),
      ),
    ),
  )

export const definition = makeDefinition<
  string,
  typeof BookmarksDescriptor.events,
  Bookmarks,
  never,
  EventLog.EventLog
>({
  descriptor: BookmarksDescriptor,
  resourceKey: (userId: string) => userId,
  userId: (userId: string) => userId,
  identityStorageKey: (userId: string) =>
    `bookmarks-eventlog-identity:${userId}`,
  compaction: BookmarkCompaction,
  layer: (_userId, runtime) =>
    Layer.merge(serviceLayer, handlerLayer(runtime)).pipe(
      Layer.provide(projectionLayer),
    ),
})
