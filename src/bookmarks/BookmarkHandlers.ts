import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as RowProjection from "../replication/RowProjection.ts"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  type Bookmark,
} from "./Bookmarks.ts"

const makeProjection = RowProjection.makeMapProjection(
  (bookmark: Bookmark) => bookmark.characterId,
)

export class Projection extends Context.Service<
  Projection,
  RowProjection.RowProjection<Bookmark, Bookmark["characterId"]>
>()("Bookmarks/Projection") {}

export const projectionLayer = Layer.effect(Projection, makeProjection)

const readBookmarks = ReadBookmarks.toLayer(
  Effect.map(
    Projection,
    (projection) => () =>
      Effect.map(
        projection.all,
        (rows) =>
          new Map(rows.map((bookmark) => [bookmark.characterId, bookmark])),
      ),
  ),
)

const writeBookmark = WriteBookmark.toLayer(
  Effect.map(Projection, (projection) =>
    EventRow.handler(BookmarkRow, projection),
  ),
)

export const layer = Layer.merge(writeBookmark, readBookmarks)
