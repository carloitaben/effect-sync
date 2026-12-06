import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import { journalOnlyHandler } from "../replication/RowProjection.ts"
import { MaterializedBookmarks } from "./BookmarkProjection.ts"
import { BookmarkRow, ReadBookmarks, WriteBookmark } from "./Bookmarks.ts"

// The live EventLog handler runs before the journal commits, so it must not
// write the projection. The durable writer is the post-commit materializer.
const writeBookmark = WriteBookmark.toLayer(journalOnlyHandler(BookmarkRow))

const readBookmarks = ReadBookmarks.toLayer(
  Effect.map(
    MaterializedBookmarks,
    (projection) => () =>
      Effect.map(
        projection.read,
        (rows) => new Map(rows.map((row) => [row.characterId, row])),
      ),
  ),
)

export const layer = Layer.merge(writeBookmark, readBookmarks)
