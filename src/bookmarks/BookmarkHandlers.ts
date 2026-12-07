import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as RowProjection from "../replication/RowProjection.ts"
import type { BookmarkProjectionRow } from "./BookmarkProjection.ts"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  type Bookmark,
} from "./Bookmarks.ts"
import { BookmarkProjectionRuntime } from "./BookmarksRuntime.ts"

const makeProjection = RowProjection.makeMapProjection(
  (bookmark: Bookmark) => bookmark.characterId,
)

export class Projection extends Context.Service<
  Projection,
  Effect.Success<typeof makeProjection>
>()("Bookmarks/Projection") {}

export const projectionLayer = Layer.effect(Projection, makeProjection)

const readBookmarks = ReadBookmarks.toLayer(
  Effect.map(
    Projection,
    (projection) => () => SubscriptionRef.get(projection.ref),
  ),
)

const writeBookmark = WriteBookmark.toLayer(
  Effect.map(Projection, (projection) =>
    EventRow.handler(BookmarkRow, projection),
  ),
)

/** Explicit in-memory adapter: independent cold oracle, not a storage fallback. */
export const layer = Layer.merge(writeBookmark, readBookmarks)

const toBookmarks = (
  rows: ReadonlyArray<BookmarkProjectionRow>,
): ReadonlyMap<string, Bookmark> =>
  new Map(
    rows.map((row) => [
      row.characterId,
      { characterId: row.characterId, createdAt: row.createdAt },
    ]),
  )

/**
 * Persistent handlers. The native EventRow handler stays journal-only: it
 * validates the payload and resolves set/patch/remove but writes no rows. The
 * materializer only runs after the journal commit (afterWrite) or on a read,
 * never inside the journal transaction.
 */
export const persistentLayer = Layer.merge(
  WriteBookmark.toLayer(RowProjection.journalOnlyHandler(BookmarkRow)),
  ReadBookmarks.toLayer(
    Effect.map(
      BookmarkProjectionRuntime,
      (runtime) => () =>
        runtime.all.pipe(
          // `ReadBookmarks` has no error channel; a projection storage failure
          // is a defect carrying the explicit ProjectionError so the Atom is a
          // visible failure rather than stale/empty healthy rows.
          Effect.orDie,
          Effect.map(toBookmarks),
        ),
    ),
  ),
)

/** Coarse changes for the persistent vertical (committed apply, hints, session). */
export const persistentChanges = Effect.map(
  BookmarkProjectionRuntime,
  (runtime) => runtime.changes,
)
