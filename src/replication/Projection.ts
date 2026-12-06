import {
  type IndexedDb,
  IndexedDbDatabase,
  IndexedDbTable,
  type IndexedDbQueryBuilder,
  type IndexedDbVersion,
} from "@effect/platform-browser"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal, EventLogMessage } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Queue from "effect/Queue"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { makeJournalHintStream } from "../sync/JournalHints.ts"
import { conflictsFor } from "./JournalReplay.ts"

type TableName<Version extends IndexedDbVersion.AnyWithProps> =
  IndexedDbTable.TableName<IndexedDbVersion.Tables<Version>>

/**
 * Shared durable materialization progress. One row per applied entry per
 * resource namespace keeps exact applied ids. P02 deliberately does not treat
 * max EventId as a checkpoint; compaction/reset policy is a P03 concern.
 */
export const ProgressTable = IndexedDbTable.make({
  name: "projection-progress",
  schema: Schema.Struct({
    namespace: Schema.String,
    entryId: Schema.String,
    appliedAt: Schema.Finite,
  }),
  keyPath: ["namespace", "entryId"],
  indexes: {
    byNamespace: "namespace",
  },
})

export class ProjectionError extends Data.TaggedError("ProjectionError")<{
  readonly operation:
    | "open"
    | "journal"
    | "progress"
    | "apply"
    | "transaction"
    | "read"
    | "invalidate"
    | "loop"
  readonly cause: unknown
}> {}

/** A defect raised when a query reads a projection whose materialization failed. */
export class ProjectionUnavailable extends Data.TaggedError(
  "ProjectionUnavailable",
)<{
  readonly error: ProjectionError
}> {
  override readonly message = `projection unavailable: ${this.error.operation}`
}

export type ProjectionStatus =
  | { readonly _tag: "idle" }
  | {
      readonly _tag: "ready"
      readonly journalEntries: number
      readonly appliedEntries: number
    }
  | { readonly _tag: "failed"; readonly error: ProjectionError }

export type ReactivityKeys =
  | ReadonlyArray<unknown>
  | Record<string, ReadonlyArray<unknown>>

export interface ProjectionResolveInput {
  readonly storeId: EventLogMessage.StoreId
  readonly entry: EventJournal.Entry
  readonly conflicts: ReadonlyArray<EventJournal.Entry>
}

/**
 * The domain-specific half of a persistent projection: the table/version
 * definition plus a decode/resolve step and an IDB-only write step.
 *
 * Infrastructure below owns startup, the journal scan, progress, transactions,
 * invalidation, status, and recovery retries. `prepare` runs before the
 * projection transaction so schema decoding and native EventRow conflict
 * resolution never sit between IndexedDB requests. `write` runs inside the
 * transaction and must issue only schema-backed IndexedDB request chains.
 */
export interface ProjectionDomain<
  Version extends IndexedDbVersion.AnyWithProps,
  Row,
  Prepared,
> {
  readonly schema: IndexedDbDatabase.IndexedDbSchema<never, Version, unknown>
  /** Domain stores written by one materialization transaction (progress is added). */
  readonly tables: ReadonlyArray<TableName<Version>>
  readonly isRelevant: (entry: EventJournal.Entry) => boolean
  readonly prepare: (
    input: ProjectionResolveInput,
  ) => Effect.Effect<Prepared, ProjectionError>
  readonly write: (input: {
    readonly qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>
    readonly storeId: EventLogMessage.StoreId
    readonly prepared: Prepared
  }) => Effect.Effect<void, ProjectionError>
  readonly read: (
    qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
  ) => Effect.Effect<ReadonlyArray<Row>, ProjectionError>
  readonly reactivityKeys: (
    entries: ReadonlyArray<EventJournal.Entry>,
  ) => ReactivityKeys
}

export interface ProjectionOptions {
  /** Account-scoped physical database for materialized rows and progress. */
  readonly database: string
  /** Physical journal database name, used only to listen for durable hints. */
  readonly journalDatabase: string
  /** Resource store identity; also namespaces progress rows (no separate option). */
  readonly storeId: EventLogMessage.StoreId
  readonly indexedDb: Layer.Layer<IndexedDb.IndexedDb>
  readonly journal: (
    database: string,
  ) => Layer.Layer<EventJournal.EventJournal, unknown>
}

export interface ProjectionService<Row> {
  /** Current materialized rows. Dies with {@link ProjectionUnavailable} when unhealthy. */
  readonly read: Effect.Effect<ReadonlyArray<Row>>
  /** Emits after a durable projection commit. */
  readonly changes: Stream.Stream<void>
  /** Emits materialization status changes, including failures. */
  readonly statusChanges: Stream.Stream<ProjectionStatus>
  /** Emits only when the health tag changes (idle/ready/failed), not on counts. */
  readonly healthChanges: Stream.Stream<void>
  readonly status: Effect.Effect<ProjectionStatus>
  /** Deterministically catch up. Never fails; failures become observable status. */
  readonly reconcile: Effect.Effect<void>
  /** Start the hint loop and projection connection if they are not open yet. */
  readonly started: Effect.Effect<void>
}

interface Opened<Version extends IndexedDbVersion.AnyWithProps> {
  readonly qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>
  readonly journal: EventJournal.EventJournal["Service"]
  readonly reactivity: {
    readonly invalidate: (keys: ReactivityKeys) => Effect.Effect<void>
  }
}

const progressOf = <Version extends IndexedDbVersion.AnyWithProps>(
  qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
) =>
  // Progress is shared across domains; the concrete Version must include it.
  qb.from(
    ProgressTable.tableName as TableName<Version>,
  ) as unknown as IndexedDbQueryBuilder.IndexedDbQuery.From<
    typeof ProgressTable
  >

const statusOr = (
  current: ProjectionStatus,
  next: ProjectionStatus,
): ProjectionStatus => {
  if (current._tag !== next._tag) return next
  if (current._tag === "ready" && next._tag === "ready")
    return current.journalEntries === next.journalEntries &&
      current.appliedEntries === next.appliedEntries
      ? current
      : next
  return current
}

/**
 * Opens lazily, materializes committed journal entries into IndexedDB, and
 * keeps exact applied ids in the same transaction. Startup recovery is the
 * first read; every hint rereads the durable journal because hints are lossy.
 */
export const makeProjection = <
  Version extends IndexedDbVersion.AnyWithProps,
  Row,
  Prepared,
>(
  domain: ProjectionDomain<Version, Row, Prepared>,
  options: ProjectionOptions,
): Effect.Effect<ProjectionService<Row>, never, Scope.Scope> =>
  Effect.gen(function* () {
    const scope = yield* Scope.Scope
    const lock = yield* Semaphore.make(1)
    const revision = yield* SubscriptionRef.make(0)
    const status = yield* SubscriptionRef.make<ProjectionStatus>({
      _tag: "idle",
    })
    const health = yield* SubscriptionRef.make<ProjectionStatus["_tag"]>("idle")
    const wake = yield* Queue.dropping<void>(1)

    let dirty = false
    let loopStarted = false
    let initialized = false
    let opened: Opened<Version> | undefined
    let appliedEntries = 0

    const signal = () => {
      dirty = true
      Queue.offerUnsafe(wake, undefined)
    }

    const setStatus = (next: ProjectionStatus) =>
      SubscriptionRef.get(status).pipe(
        Effect.flatMap((current) => {
          const resolved = statusOr(current, next)
          if (resolved === current) return Effect.void
          return SubscriptionRef.set(status, resolved).pipe(
            Effect.andThen(
              resolved._tag === current._tag
                ? Effect.void
                : SubscriptionRef.set(health, resolved._tag),
            ),
          )
        }),
      )

    const setFailed = (error: ProjectionError) =>
      setStatus({ _tag: "failed", error })

    /**
     * Record typed failures and unexpected defects as observable status so a
     * background materializer never dies silently after a stale success.
     * Interruption still propagates, so scope disposal stops the loop.
     */
    const settle = (
      effect: Effect.Effect<void, ProjectionError>,
    ): Effect.Effect<void> =>
      effect.pipe(
        Effect.catchCauseIf(
          (cause) => !Cause.hasInterruptsOnly(cause),
          (cause) => {
            const typed = Cause.findErrorOption(cause)
            return setFailed(
              typed._tag === "Some"
                ? typed.value
                : new ProjectionError({ operation: "loop", cause }),
            )
          },
        ),
        Effect.orElseSucceed(() => undefined),
      )

    const ensureLoop: Effect.Effect<void> = Effect.suspend(() => {
      if (loopStarted) return Effect.void
      return Effect.gen(function* () {
        const hints = yield* makeJournalHintStream(
          options.journalDatabase,
        ).pipe(Effect.provideService(Scope.Scope, scope))
        yield* hints.pipe(
          Stream.runForEach(() => Effect.sync(signal)),
          Effect.forkIn(scope),
        )
        // The scoped coalescing loop survives individual failures and defects:
        // every hint retries from durable progress rather than leaving stale
        // success. Interrupt-only causes still stop the loop on disposal.
        yield* Effect.forever(
          Effect.gen(function* () {
            yield* Queue.take(wake)
            while (dirty) {
              dirty = false
              yield* reconcile
            }
          }).pipe(
            Effect.catchCauseIf(
              (cause) => !Cause.hasInterruptsOnly(cause),
              (cause) =>
                setFailed(new ProjectionError({ operation: "loop", cause })),
            ),
          ),
        ).pipe(Effect.forkIn(scope))
        loopStarted = true
      })
    })

    // Each open attempt owns a child scope. A failed attempt closes every
    // connection it acquired; a successful one is retained until the replica
    // scope is released.
    const openProjection: Effect.Effect<
      Opened<Version>,
      ProjectionError
    > = Effect.gen(function* () {
      const attempt = yield* Scope.make()
      const result = yield* Effect.exit(
        Effect.gen(function* () {
          const databaseContext = yield* Layer.buildWithScope(
            domain.schema
              .layer(options.database)
              .pipe(Layer.provide(options.indexedDb)),
            attempt,
          )
          const database = Context.get(
            databaseContext,
            IndexedDbDatabase.IndexedDbDatabase,
          )
          const qb = yield* domain.schema.getQueryBuilder.pipe(
            Effect.provideService(
              IndexedDbDatabase.IndexedDbDatabase,
              database,
            ),
          )
          const journalContext = yield* Layer.buildWithScope(
            // Platform journal failures are converted to a tagged boundary error here.
            // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
            options.journal(options.journalDatabase),
            attempt,
          )
          return {
            qb,
            journal: Context.get(journalContext, EventJournal.EventJournal),
            reactivity: database.reactivity,
          }
        }),
      )
      if (Exit.isFailure(result)) {
        yield* Scope.close(attempt, result)
        return yield* Effect.failCause(result.cause)
      }
      yield* Scope.addFinalizer(scope, Scope.close(attempt, Exit.void))
      return result.value
    }).pipe(
      Effect.mapError(
        (cause) => new ProjectionError({ operation: "open", cause }),
      ),
    )

    const ensureOpen = Effect.suspend(() => {
      if (opened !== undefined) return Effect.succeed(opened)
      return openProjection.pipe(
        Effect.tap((value) =>
          Effect.sync(() => {
            opened = value
          }),
        ),
      )
    })

    const attemptReconcile = (
      value: Opened<Version>,
    ): Effect.Effect<void, ProjectionError> =>
      Effect.gen(function* () {
        const entries = yield* value.journal.entries.pipe(
          Effect.mapBoth({
            onFailure: (cause) =>
              new ProjectionError({ operation: "journal", cause }),
            onSuccess: (entries) =>
              [...entries].sort((a, b) =>
                EventJournal.EntryIdOrder(a.id, b.id),
              ),
          }),
        )
        const progress = yield* progressOf(value.qb)
          .select("byNamespace")
          .equals(options.storeId)
          .pipe(
            Effect.mapError(
              (cause) => new ProjectionError({ operation: "progress", cause }),
            ),
          )
        const applied = new Set(progress.map((row) => row.entryId))
        const pending = entries.filter(
          (entry) => domain.isRelevant(entry) && !applied.has(entry.idString),
        )
        if (pending.length === 0) {
          yield* setStatus({
            _tag: "ready",
            journalEntries: entries.length,
            appliedEntries,
          })
          return
        }
        const batch = pending.map((entry) => ({
          entry,
          conflicts: conflictsFor(entries, entry),
        }))
        // Decode and resolve before opening the transaction. A poison entry
        // halts the whole batch as an observable failure; nothing is skipped.
        const prepared = yield* Effect.forEach(batch, ({ entry, conflicts }) =>
          domain.prepare({
            storeId: options.storeId,
            entry,
            conflicts,
          }),
        )
        yield* value.qb
          .withTransaction({
            tables: [
              ProgressTable.tableName as TableName<Version>,
              ...domain.tables,
            ],
            mode: "readwrite",
          })(
            Effect.gen(function* () {
              yield* Effect.forEach(
                prepared,
                (prepared) =>
                  domain.write({
                    qb: value.qb,
                    storeId: options.storeId,
                    prepared,
                  }),
                { discard: true },
              )
              yield* progressOf(value.qb).upsertAll(
                pending.map((entry) => ({
                  namespace: options.storeId,
                  entryId: entry.idString,
                  appliedAt: Date.now(),
                })),
              )
            }),
          )
          .pipe(
            Effect.catchCauseIf(
              (cause) => !Cause.hasInterruptsOnly(cause),
              (cause) =>
                Effect.fail(
                  new ProjectionError({ operation: "transaction", cause }),
                ),
            ),
            Effect.mapError((cause) =>
              cause instanceof ProjectionError
                ? cause
                : new ProjectionError({ operation: "transaction", cause }),
            ),
          )
        // Invalidate only after the transaction committed and is visible.
        yield* value.reactivity
          .invalidate(domain.reactivityKeys(pending))
          .pipe(
            Effect.mapError(
              (cause) =>
                new ProjectionError({ operation: "invalidate", cause }),
            ),
          )
        appliedEntries += pending.length
        yield* setStatus({
          _tag: "ready",
          journalEntries: entries.length,
          appliedEntries,
        })
        yield* SubscriptionRef.update(revision, (value) => value + 1)
      })

    // Startup reconciles once; an explicit reconcile always catches up.
    const sync = (always: boolean): Effect.Effect<void> =>
      settle(
        lock.withPermit(
          Effect.gen(function* () {
            yield* ensureLoop
            const value = yield* ensureOpen
            if (always || !initialized) {
              yield* attemptReconcile(value)
              initialized = true
            }
          }),
        ),
      )

    const started = sync(false)
    const reconcile = sync(true)

    const read: Effect.Effect<ReadonlyArray<Row>> = started.pipe(
      Effect.andThen(
        Effect.suspend(() => {
          if (opened === undefined)
            return Effect.die(
              new ProjectionUnavailable({
                error: new ProjectionError({
                  operation: "open",
                  cause: new Error("projection did not open"),
                }),
              }),
            )
          const value = opened
          return SubscriptionRef.get(status).pipe(
            Effect.flatMap((current) =>
              current._tag === "failed"
                ? Effect.die(
                    new ProjectionUnavailable({ error: current.error }),
                  )
                : domain.read(value.qb).pipe(Effect.orDie),
            ),
          )
        }),
      ),
    )

    return {
      read,
      changes: SubscriptionRef.changes(revision).pipe(
        Stream.map(() => undefined),
      ),
      statusChanges: SubscriptionRef.changes(status),
      healthChanges: SubscriptionRef.changes(health).pipe(
        // Skip the replayed current tag; existing subscribers are woken only by
        // a real idle/ready/failed transition, including fail -> ready recovery.
        Stream.drop(1),
        Stream.map(() => undefined),
      ),
      status: SubscriptionRef.get(status),
      reconcile,
      started,
    }
  })
