import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import type { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as Mutation from "../replication/Mutation.ts"
import {
  makeProjection,
  makeProjectionWriteGate,
  ProjectionWriteGate,
  type ProjectionResetGate,
} from "../replication/Projection.ts"
import type { ProjectionDatabase } from "../replication/ProjectionDatabase.ts"
import {
  AccountProjection,
  type AccountProjectionVersion,
} from "../sync/AccountProjection.ts"
import { discardGate, localProjection } from "../sync/BrowserPlatform.ts"
import * as BookmarkHandlers from "./BookmarkHandlers.ts"
import {
  BookmarkProjectionDomain,
  BookmarkProjectionTable,
  MaterializedBookmarks,
} from "./BookmarkProjection.ts"
import * as BookmarkProjectionHandlers from "./BookmarkProjectionHandlers.ts"
import {
  BookmarkCompaction,
  BookmarksDefinition,
  ReadBookmarks,
} from "./Bookmarks.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"

const resource = {
  name: "bookmarks",
  resource: BookmarksDescriptor.resource,
  compaction: BookmarkCompaction,
}

export interface PersistentOptions {
  /**
   * Journal source for materialization. Production uses the existing
   * no-discard `localProjection.journal`; the account runtime passes its own
   * no-discard account journal so Node tests can supply a durable memory journal.
   */
  readonly journal?: (
    database: string,
  ) => Layer.Layer<EventJournal.EventJournal, unknown>
  /**
   * Test plumbing only. The default derives the real scheduled-discard marker
   * transport from the account platform's persistent storage.
   */
  readonly resetGate?: ProjectionResetGate
}

const locals = (
  accountProjection: ProjectionDatabase<typeof AccountProjectionVersion>,
  options: PersistentOptions,
) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const scope = yield* Scope.Scope
      const bound = yield* BrowserReplica.BoundOwner
      const platform = bound.account.platform
      const address = platform.resolveAddress(
        bound.config.resource.journalDatabase(bound.config.resourceKey),
      )
      const journalDatabase = address.database
      const storeId = bound.config.resource.make(bound.config.resourceKey)
      // The fence-first reset needs the existing scheduled-discard marker. The
      // persistent layer always bundles it, so the resource cannot forget the
      // pending/gate configuration and silently lose reset fencing.
      const storageContext = yield* Layer.buildWithScope(
        platform.persistent,
        scope,
      )
      const storage = Context.get(storageContext, KeyValueStore.KeyValueStore)
      const resetGate = options.resetGate ?? discardGate(address, storage)
      const projection = yield* makeProjection(BookmarkProjectionDomain, {
        database: accountProjection,
        journalDatabase,
        storeId,
        journal: options.journal ?? localProjection.journal,
        resetGate,
        // The existing focus/pageshow/visibility signals cover a missed
        // journal/projection hint without a poll.
        recoveryHints: platform.recoveryHints,
      })
      const writeGate = yield* makeProjectionWriteGate({
        database: accountProjection,
        storeId,
        scheduled: resetGate.scheduled,
      })
      // Projection materialization is post-commit; awaiting it here preserves
      // read-your-write without adding a second optimistic view.
      return Layer.mergeAll(
        Layer.succeed(MaterializedBookmarks, projection),
        Layer.succeed(ProjectionWriteGate, writeGate),
        // Keyed observation of this resource's collection. Unregistered queries
        // keep the coarse committed/health fallback in `changes`.
        Layer.succeed(BrowserReplica.QueryObserver, {
          observe: (operation, _payload, effect) =>
            operation === ReadBookmarks
              ? projection.observeCollection(
                  BookmarkProjectionTable.tableName,
                  effect,
                )
              : undefined,
        }),
        Layer.succeed(Mutation.ClientLifecycle, {
          afterApply: () => Effect.void,
          afterWrite: () => projection.reconcile,
        }),
      )
    }),
  )

/**
 * The production bookmark vertical: durable materialization through the shared,
 * lazy `AccountProjection` owner. It requires the account-owned service so the
 * projection and its pre-commit write gate share one connection; no resource
 * opens its own database.
 */
export const layer = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
  options: PersistentOptions = {},
) =>
  Layer.unwrap(
    Effect.map(AccountProjection, (accountProjection) =>
      BrowserReplica.layer(
        BrowserReplica.accountResource(layerOwner, resource),
        {
          name: resource.name,
          definition: BookmarksDefinition,
          handlers: BookmarkProjectionHandlers.layer,
          locals: locals(accountProjection, options),
          changes: Effect.map(MaterializedBookmarks, (projection) =>
            // Committed rows and health transitions are separate service
            // signals; a mounted query must wake on both, including recovery
            // with no new entry and a reload-required transition.
            Stream.merge(projection.changes, projection.healthChanges),
          ),
        },
      ),
    ),
  )

/**
 * Explicit native-memory storage adapter. It is an optional strategy and an
 * independent oracle, never a legacy fallback selected by environment.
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
  })
