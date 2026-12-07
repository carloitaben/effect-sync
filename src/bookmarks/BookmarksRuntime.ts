import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as PubSub from "effect/PubSub"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import type { AccountProjection } from "../replication/AccountProjection.ts"
import type { AccountProjectionVersion } from "../replication/AccountProjectionSchema.ts"
import {
  ProjectionBindingError,
  ProjectionError,
  type MaterializationResult,
  type ProjectionFailure,
} from "../replication/ProjectionMaterializer.ts"
import type { ReplicaPlatform } from "../replication/ReplicaPlatform.ts"
import { makeJournalHintStream } from "../sync/JournalHints.ts"
import { makeBookmarkProjection } from "./BookmarkMaterializer.ts"
import type { BookmarkProjectionRow } from "./BookmarkProjection.ts"
import { BookmarksDescriptor } from "./BookmarksDescriptor.ts"

/**
 * The persistent bookmark vertical for one account runtime. The underlying
 * `AccountProjection` owner is created once per account (ReplicaRuntime) and is
 * shared by every resource layer; this runtime only memoizes the per-journal
 * materializer and the reconcile lifecycle on top of it.
 *
 * Reads always reconcile first. The durable journal is authoritative, so a
 * query never serves persisted rows before the missing journal entries (or an
 * unknown/reset/repair state) have been resolved.
 */
type RuntimeFailure = ProjectionFailure | ProjectionBindingError

export interface BookmarkProjectionRuntimeShape {
  readonly rebuild: Effect.Effect<MaterializationResult, RuntimeFailure>
  readonly all: Effect.Effect<
    ReadonlyArray<BookmarkProjectionRow>,
    RuntimeFailure
  >
  /** Coarse invalidation: committed materialization, journal hints, resume, session health. */
  readonly changes: Stream.Stream<void>
  /**
   * Post-durable-commit projection refresh. The journal commit already
   * succeeded, so this never fails the mutation; a persistent storage failure
   * surfaces on the next read instead (`Effect<void>` cannot carry a domain
   * mutation rejection).
   */
  readonly afterWrite: Effect.Effect<void>
}

export class BookmarkProjectionRuntime extends Context.Service<
  BookmarkProjectionRuntime,
  BookmarkProjectionRuntimeShape
>()("Bookmarks/ProjectionRuntime") {}

const journalReadFailure = (cause: unknown): ProjectionError =>
  new ProjectionError({ operation: "journal-read", cause })

const asProjectionFailure = (
  cause: unknown,
): ProjectionFailure | ProjectionBindingError =>
  cause instanceof ProjectionBindingError || cause instanceof ProjectionError
    ? cause
    : journalReadFailure(cause)

export const make = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof AccountProjectionVersion>
  readonly platform: ReplicaPlatform
}): Effect.Effect<
  BookmarkProjectionRuntimeShape,
  RuntimeFailure,
  Scope.Scope
> =>
  Effect.gen(function* () {
    const scope = yield* Effect.scope
    const database = options.platform.resolveAddress(
      BookmarksDescriptor.resource.journalDatabase(options.account),
    ).database
    const hints = yield* makeJournalHintStream(database)
    const signals = yield* PubSub.unbounded<void>()

    // The journal connection opens lazily, on the first reconcile, not while the
    // replica layer is merely constructed. A failure is sticky for this replica
    // scope: storage failure is explicit, never an empty projection.
    const acquireMaterializer = Effect.gen(function* () {
      // The platform journal layer widens acquisition failure to `unknown`;
      // `asProjectionFailure` maps it to an explicit ProjectionError.
      // oxlint-disable effecttsgo/any-unknown-in-error-context
      const journalLayer = options.platform.journal(database)
      const context = yield* Layer.buildWithScope(journalLayer, scope)
      // oxlint-enable effecttsgo/any-unknown-in-error-context
      const journal = Context.get(context, EventJournal.EventJournal)
      return yield* makeBookmarkProjection({
        account: options.account,
        owner: options.owner,
        journal,
      })
    }).pipe(Effect.mapError(asProjectionFailure))
    const getMaterializer = yield* Effect.cached(acquireMaterializer)

    // Warm the owner before the materializer takes the journal lock, so a slow
    // first IndexedDB open is not held under the cross-tab journal lock.
    const runApply = getMaterializer.pipe(
      Effect.flatMap((materializer) =>
        options.owner.acquire.pipe(Effect.andThen(materializer.apply)),
      ),
    )
    const runRebuild = getMaterializer.pipe(
      Effect.flatMap((materializer) =>
        options.owner.acquire.pipe(Effect.andThen(materializer.rebuild)),
      ),
    )

    const all = runApply.pipe(
      Effect.andThen(getMaterializer),
      Effect.flatMap((materializer) => materializer.all),
    )

    const afterWrite = runApply.pipe(
      Effect.asVoid,
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.gen(function* () {
              yield* Effect.logWarning(
                "bookmark projection refresh after write failed",
                cause,
              )
              // Re-run mounted queries so the storage failure becomes the
              // visible Atom error state rather than stale healthy rows.
              yield* PubSub.publish(signals, undefined)
            }),
      ),
    )

    // The materializer is lazy, so its own committed stream is unwrapped only
    // when a read has created it. A creation failure stays visible through
    // `apply`; the change stream must not terminate the query subscription.
    const materializerChanges = Stream.unwrap(
      getMaterializer.pipe(
        Effect.map((materializer) => materializer.changes),
        Effect.catchCause(() =>
          Effect.succeed(Stream.empty as Stream.Stream<void>),
        ),
      ),
    )
    const session: Stream.Stream<void> = options.owner.sessionChanges.pipe(
      Stream.map(() => undefined),
    )
    const changes = Stream.mergeAll(
      [
        // Match `SubscriptionRef.changes`: emit once on mount so a query
        // reconciles the journal before it serves any persisted rows.
        Stream.make(undefined),
        materializerChanges,
        Stream.fromPubSub(signals),
        hints,
        options.platform.recoveryHints,
        session,
      ],
      { concurrency: "unbounded", bufferSize: 1 },
    )

    return {
      rebuild: runRebuild,
      all,
      changes,
      afterWrite,
    }
  })
