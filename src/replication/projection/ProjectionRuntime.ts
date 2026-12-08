import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as PubSub from "effect/PubSub"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import type { ProjectionSession } from "../browser/AccountProjection.ts"
import { makeJournalHintStream } from "../browser/JournalHints.ts"
import type { ReplicaPlatform } from "../ReplicaPlatform.ts"
import {
  ProjectionBindingError,
  ProjectionError,
  type MaterializationResult,
  type ProjectionFailure,
  type ProjectionMaterializer,
} from "./ProjectionMaterializer.ts"

export type ProjectionRuntimeFailure =
  | ProjectionFailure
  | ProjectionBindingError

export interface ProjectionRuntimeShape<Row> {
  readonly rebuild: Effect.Effect<
    MaterializationResult,
    ProjectionRuntimeFailure
  >
  readonly all: Effect.Effect<ReadonlyArray<Row>, ProjectionRuntimeFailure>
  /** Current durable rows without another journal apply. */
  readonly persisted: Effect.Effect<
    ReadonlyArray<Row>,
    ProjectionRuntimeFailure
  >
  /** Coarse invalidation: committed materialization, journal hints, resume, session health. */
  readonly changes: Stream.Stream<void>
  /**
   * Post-durable-commit refresh. The journal commit already succeeded, so this
   * never fails the mutation; a persistent storage failure surfaces on the next
   * read instead (`Effect<void>` cannot carry a domain mutation rejection).
   */
  readonly afterWrite: Effect.Effect<void>
}

const journalReadFailure = (cause: unknown): ProjectionError =>
  new ProjectionError({ operation: "journal-read", cause })

const asProjectionFailure = (
  cause: unknown,
): ProjectionFailure | ProjectionBindingError =>
  cause instanceof ProjectionBindingError || cause instanceof ProjectionError
    ? cause
    : journalReadFailure(cause)

/**
 * Shared lifecycle for one resource's persistent projection: lazy journal and
 * materializer acquisition, apply-first reads, post-commit refresh, and the
 * coarse change stream. Vertical-specific adapters supply only the relation
 * between the logical journal and their materializer.
 */
export const makeProjectionRuntime = <Row, R = never>(options: {
  /** Failure log label; no behavior depends on it. */
  readonly label: string
  readonly owner: ProjectionSession
  readonly platform: ReplicaPlatform
  readonly journalDatabase: string
  readonly makeMaterializer: (
    journal: EventJournal.EventJournal["Service"],
  ) => Effect.Effect<ProjectionMaterializer<Row>, ProjectionBindingError, R>
}): Effect.Effect<
  ProjectionRuntimeShape<Row>,
  ProjectionRuntimeFailure,
  Scope.Scope | R
> =>
  Effect.gen(function* () {
    const scope = yield* Effect.scope
    const database = options.platform.resolveAddress(
      options.journalDatabase,
    ).database
    const hints = yield* makeJournalHintStream(database)
    const signals = yield* PubSub.unbounded<void>()

    // The journal connection is acquired on first use, not at layer
    // construction: by a read/rebuild or by consuming the change stream (the
    // character seed retry consumes it at replica init). The account-projection
    // owner database itself stays lazy until the first read/rebuild. A failure
    // is sticky for this replica scope: storage failure is explicit, never an
    // empty projection.
    const acquireMaterializer = Effect.gen(function* () {
      // The platform journal layer widens acquisition failure to `unknown`;
      // `asProjectionFailure` maps it to an explicit ProjectionError.
      // oxlint-disable effecttsgo/any-unknown-in-error-context
      const journalLayer = options.platform.journal(database)
      const context = yield* Layer.buildWithScope(journalLayer, scope)
      // oxlint-enable effecttsgo/any-unknown-in-error-context
      const journal = Context.get(context, EventJournal.EventJournal)
      return yield* options.makeMaterializer(journal)
    }).pipe(Effect.mapError(asProjectionFailure))
    // Resolve the materializer's environment once, at construction. The cached
    // acquisition is environment-free, so reads and rebuilds never re-require
    // a service the composition already supplied.
    const environment = yield* Effect.context<R>()
    const getMaterializer = yield* Effect.cached(
      acquireMaterializer.pipe(Effect.provide(environment)),
    )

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

    // Post-materialization reads use this: the journal was just applied by the
    // write path, so re-reading persisted rows must not apply again.
    const persisted = getMaterializer.pipe(
      Effect.flatMap((materializer) => materializer.all),
    )

    const afterWrite = runApply.pipe(
      Effect.asVoid,
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.gen(function* () {
              yield* Effect.logWarning(
                `${options.label} projection refresh after write failed`,
                cause,
              )
              // Re-run mounted queries so the storage failure becomes the
              // visible Atom error state rather than stale healthy rows.
              yield* PubSub.publish(signals, undefined)
            }),
      ),
    )

    // The materializer is acquired on first use, so its committed stream is
    // unwrapped only once the change stream is consumed (or a read has created
    // it). A creation failure stays visible through `apply`; the change stream
    // must not terminate the query subscription.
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
      persisted,
      changes,
      afterWrite,
    }
  })
