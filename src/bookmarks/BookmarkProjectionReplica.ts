import { IndexedDb } from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import type { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as Mutation from "../replication/Mutation.ts"
import { makeProjection } from "../replication/Projection.ts"
import { localProjection } from "../sync/BrowserPlatform.ts"
import {
  BookmarkProjectionDomain,
  MaterializedBookmarks,
} from "./BookmarkProjection.ts"
import * as BookmarkProjectionHandlers from "./BookmarkProjectionHandlers.ts"
import { BookmarkCompaction, BookmarksDefinition } from "./Bookmarks.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"

const resource = {
  name: "bookmarks",
  resource: BookmarksDescriptor.resource,
  compaction: BookmarkCompaction,
}

export interface ExperimentalOptions {
  /**
   * Reads the authoritative journal without the discard side effect. The
   * default is the existing no-discard `localProjection.journal` export.
   */
  readonly journal?: (
    database: string,
  ) => Layer.Layer<EventJournal.EventJournal, unknown>
  readonly indexedDb?: Layer.Layer<IndexedDb.IndexedDb>
}

/**
 * Experimental bookmark slice. It is deliberately separate from
 * `BookmarksReplica.layer`: production stays on the in-memory projection until
 * P03 recovery/concurrency gates pass.
 */
const locals = (options: ExperimentalOptions) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const bound = yield* BrowserReplica.BoundOwner
      const platform = bound.account.platform
      const database = platform.resolveAddress("projection").database
      const journalDatabase = platform.resolveAddress(
        bound.config.resource.journalDatabase(bound.config.resourceKey),
      ).database
      const storeId = bound.config.resource.make(bound.config.resourceKey)
      const projection = yield* makeProjection(BookmarkProjectionDomain, {
        database,
        journalDatabase,
        storeId,
        indexedDb: options.indexedDb ?? IndexedDb.layerWindow,
        journal: options.journal ?? localProjection.journal,
      })
      // Projection materialization is post-commit; awaiting it here preserves
      // read-your-write without adding a second optimistic view.
      return Layer.mergeAll(
        Layer.succeed(MaterializedBookmarks, projection),
        Layer.succeed(Mutation.ClientLifecycle, {
          afterApply: () => Effect.void,
          afterWrite: () => projection.reconcile,
        }),
      )
    }),
  )

export const layer = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
  options: ExperimentalOptions = {},
) =>
  BrowserReplica.layer(BrowserReplica.accountResource(layerOwner, resource), {
    name: resource.name,
    definition: BookmarksDefinition,
    handlers: BookmarkProjectionHandlers.layer,
    locals: locals(options),
    changes: Effect.map(MaterializedBookmarks, (projection) =>
      // Committed rows and health transitions are separate service signals; a
      // mounted query must wake on both, including recovery with no new entry.
      Stream.merge(projection.changes, projection.healthChanges),
    ),
  })
