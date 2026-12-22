import {
  IndexedDbQueryBuilder,
  IndexedDbTable,
  type IndexedDbVersion,
} from "@effect/platform-browser"
import * as Cause from "effect/Cause"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal, type EventLogMessage } from "effect/eventlog"
import * as PubSub from "effect/PubSub"
import * as Ref from "effect/Ref"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import type { Handle, ProjectionAccess } from "../browser/AccountProjection.ts"
import { makeConflictLookup } from "../JournalReplay.ts"
import {
  ProjectionBindingError,
  ProjectionError,
  ProjectionRepairRequired,
  type ProjectionDatabaseMismatch,
  type ProjectionOperation,
  type ProjectionRepairReason,
  type SessionError,
} from "./ProjectionErrors.ts"
import {
  type ProjectionControlNames,
  type ProjectionControlVersion,
  ProjectionMetaTable,
  ProjectionProgressTable,
  type ProjectionMetaRow,
  type ProjectionProgressRow,
} from "./ProjectionSchema.ts"

export {
  ProjectionBindingError,
  ProjectionError,
  ProjectionRepairRequired,
  type ProjectionOperation,
  type ProjectionRepairReason,
} from "./ProjectionErrors.ts"

/**
 * Materialization is generic over the caller's resource table; the native
 * version is always that table plus the shared control tables, so every store a
 * transaction names is declared by construction.
 */
type ProjectionTables<Version extends IndexedDbVersion.AnyWithProps> =
  IndexedDbVersion.Tables<Version>
type ProjectionQueryBuilder<Version extends IndexedDbVersion.AnyWithProps> =
  IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>

export type ProjectionFailure =
  | ProjectionError
  | ProjectionRepairRequired
  | ProjectionDatabaseMismatch
  | SessionError

class CasConflict extends Data.TaggedError("ProjectionCasConflict")<{}> {}

type Health =
  | { readonly _tag: "Healthy" }
  | { readonly _tag: "Repair"; readonly reason: ProjectionRepairReason }

/** One resolved row operation produced by a domain's native EventRow adapter. */
export type ProjectionRowOp<Row> =
  | { readonly _tag: "set"; readonly row: Row }
  | {
      readonly _tag: "patch"
      readonly key: string
      readonly fields: Partial<Row>
    }
  /**
   * Resolve a nested row state from the current durable/staged row. The
   * reducer runs outside the write transaction, so a domain can model a
   * presence/removal state that a partial `patch` cannot express safely.
   */
  | {
      readonly _tag: "modify"
      readonly key: string
      readonly reduce: (current: Row | undefined) => Row | undefined
    }
  | { readonly _tag: "remove"; readonly key: string }

/** The final row state for one affected key, prepared outside the write tx. */
export type ProjectionRowChange<Row> =
  | { readonly _tag: "upsert"; readonly row: Row }
  | { readonly _tag: "delete"; readonly key: string }

/**
 * The small resource-specific half of materialization. `prepare` resolves one
 * missing journal entry with the full journal as conflicts and returns only
 * row operations; it never opens an IndexedDB transaction. Reads and writes stay
 * namespace-scoped so sibling resources can share one physical table.
 */
export interface ProjectionDomain<
  Version extends IndexedDbVersion.AnyWithProps,
  Row,
  R = never,
> {
  readonly schemaVersion: number
  readonly table: IndexedDbTable.TableName<ProjectionTables<Version>>
  readonly isRelevant: (entry: EventJournal.Entry) => boolean
  readonly keyOf: (row: Row) => string
  readonly prepare: (options: {
    readonly storeId: EventLogMessage.StoreId
    readonly entry: EventJournal.Entry
    readonly conflicts: ReadonlyArray<EventJournal.Entry>
  }) => Effect.Effect<ReadonlyArray<ProjectionRowOp<Row>>, ProjectionError, R>
  readonly readRows: (
    qb: ProjectionQueryBuilder<Version>,
    namespace: string,
  ) => Effect.Effect<ReadonlyArray<Row>, ProjectionError>
  readonly readRow: (
    qb: ProjectionQueryBuilder<Version>,
    namespace: string,
    key: string,
  ) => Effect.Effect<Row | undefined, ProjectionError>
  readonly clearRows: (
    qb: ProjectionQueryBuilder<Version>,
    namespace: string,
  ) => Effect.Effect<void, ProjectionError>
  readonly writeRows: (
    qb: ProjectionQueryBuilder<Version>,
    namespace: string,
    changes: ReadonlyArray<ProjectionRowChange<Row>>,
  ) => Effect.Effect<void, ProjectionError>
}

export interface MaterializationResult {
  /** The durable revision after commit, or the unchanged revision for a no-op. */
  readonly revision: number
  readonly appliedEntries: number
  readonly changedRows: number
  readonly rebuilt: boolean
}

export interface ProjectionMaterializer<Row> {
  readonly changes: Stream.Stream<void>
  /** Materialize journal entries not yet in durable progress. */
  readonly apply: Effect.Effect<MaterializationResult, ProjectionFailure>
  /** Rebuild this resource's derived rows and progress from the journal. */
  readonly rebuild: Effect.Effect<MaterializationResult, ProjectionFailure>
  readonly all: Effect.Effect<ReadonlyArray<Row>, ProjectionFailure>
  readonly get: (
    key: string,
  ) => Effect.Effect<Row | undefined, ProjectionFailure>
}

/**
 * Durable control state. Derived rows are read only when meta is absent, so
 * orphan rows cannot even be named once a meta row exists.
 */
type ControlSnapshot<Row> =
  | {
      readonly meta: ProjectionMetaRow
      readonly revision: number
      readonly progress: ReadonlyArray<ProjectionProgressRow>
    }
  | {
      readonly meta: undefined
      readonly revision: 0
      readonly progress: ReadonlyArray<ProjectionProgressRow>
      readonly orphanRows: ReadonlyArray<Row>
    }

type RebuildSnapshot = {
  readonly meta: ProjectionMetaRow | undefined
  readonly revision: number
}

type PreparedRebuild = {
  readonly snapshot: RebuildSnapshot
  readonly entries: ReadonlyArray<EventJournal.Entry>
}

const maxAttempts = 4

const projectionError = (
  operation: ProjectionOperation,
  cause: unknown,
): ProjectionError => new ProjectionError({ operation, cause })

/**
 * Control rows are read through the control-only native version. It is a
 * subset of every projection version, so the same open query builder satisfies
 * it; the transaction table list still comes from the caller's version.
 */
type ControlQueryBuilder = ProjectionQueryBuilder<ProjectionControlVersion>

const controlQueryBuilder = <Version extends IndexedDbVersion.AnyWithProps>(
  qb: ProjectionQueryBuilder<Version>,
): ControlQueryBuilder => qb as unknown as ControlQueryBuilder

const metaTableOf = (qb: ControlQueryBuilder) =>
  qb.from(ProjectionMetaTable.tableName)

const progressTableOf = (qb: ControlQueryBuilder) =>
  qb.from(ProjectionProgressTable.tableName)

/** Wrap only native query-builder failures; every other typed error passes through. */
const mapQueryFailure = <A, E, R>(
  operation: ProjectionOperation,
  effect: Effect.Effect<A, E | IndexedDbQueryBuilder.IndexedDbQueryError, R>,
): Effect.Effect<A, E | ProjectionError, R> =>
  Effect.catchTag(effect, "IndexedDbQueryError", (cause) =>
    Effect.fail(projectionError(operation, cause)),
  )

const readMeta = (
  qb: ControlQueryBuilder,
  namespace: string,
): Effect.Effect<
  ProjectionMetaRow | undefined,
  IndexedDbQueryBuilder.IndexedDbQueryError
> =>
  metaTableOf(qb)
    .select()
    .equals(namespace)
    .pipe(Effect.map((rows) => rows[0]))

const readProgress = (
  qb: ControlQueryBuilder,
  namespace: string,
): Effect.Effect<
  ReadonlyArray<ProjectionProgressRow>,
  IndexedDbQueryBuilder.IndexedDbQueryError
> => progressTableOf(qb).select("byNamespace").equals(namespace)

const requireCurrentSchema = (
  meta: ProjectionMetaRow | undefined,
  schemaVersion: number,
) =>
  meta !== undefined && meta.schemaVersion !== schemaVersion
    ? Effect.fail(
        new ProjectionRepairRequired({
          reason:
            meta.schemaVersion > schemaVersion
              ? "schema-newer"
              : "schema-version",
        }),
      )
    : Effect.void

const requireNotNewerSchema = (
  meta: ProjectionMetaRow | undefined,
  schemaVersion: number,
) =>
  meta !== undefined && meta.schemaVersion > schemaVersion
    ? Effect.fail(new ProjectionRepairRequired({ reason: "schema-newer" }))
    : Effect.void

const sortJournal = (
  entries: ReadonlyArray<EventJournal.Entry>,
): ReadonlyArray<EventJournal.Entry> =>
  [...entries].sort((a, b) => EventJournal.EntryIdOrder(a.id, b.id))

const progressRows = (
  namespace: string,
  entries: ReadonlyArray<EventJournal.Entry>,
): ReadonlyArray<ProjectionProgressRow> =>
  entries.map((entry) => ({ namespace, entryId: entry.idString }))

/**
 * Create the minimal materialization seam for one account/resource namespace.
 * The journal is only read here; it is never deleted, and a commit writes rows,
 * progress, and the monotonic revision in one native transaction.
 */
export const makeProjectionMaterializer = <
  Row,
  Version extends IndexedDbVersion.AnyWithProps,
  R = never,
>(options: {
  /**
   * The explicit typed owner seam. Ordinary composition supplies the checked
   * capability's `use` (which validates the real tables first); specialized
   * and infrastructure tests may pass an `AccountProjection` directly.
   */
  readonly owner: ProjectionAccess<Version>
  readonly journal: EventJournal.EventJournal["Service"]
  readonly storeId: EventLogMessage.StoreId
  /**
   * The resource this materializer is bound to: the account for private
   * account journals (bookmarks), the character ID for per-character journals.
   * The owning account is fixed by the composition root that supplies the
   * per-account `owner`; no ambient account token is consulted here.
   */
  readonly binding: {
    readonly parse: (storeId: string) => string | undefined
    readonly resourceKey: string
  }
  /** The shared control-table names of the caller's native version. */
  readonly controls: ProjectionControlNames<Version>
  readonly domain: ProjectionDomain<Version, Row, R>
}): Effect.Effect<ProjectionMaterializer<Row>, ProjectionBindingError, R> =>
  Effect.gen(function* () {
    // Capture the domain's environment once: `prepare` is the only hook that
    // may need services, and every later apply/rebuild call is environment-free.
    const domainContext = yield* Effect.context<R>()
    const namespace = String(options.storeId)
    if (options.binding.parse(namespace) !== options.binding.resourceKey)
      return yield* new ProjectionBindingError({
        storeId: namespace,
        resourceKey: options.binding.resourceKey,
      })

    const { owner, journal, domain, storeId, controls } = options
    const permit = yield* Semaphore.make(1)
    const knownRevision = yield* Ref.make(0)
    const health = yield* Ref.make<Health>({ _tag: "Healthy" })
    const committed = yield* PubSub.unbounded<void>()
    const tables = [domain.table, controls.meta, controls.progress] as const

    /**
     * A closed native connection throws an InvalidStateError synchronously
     * while the transaction is being created, before the typed body runs. Only
     * that exact pre-body die is mapped to the typed read failure; every other
     * cause (including body defects, interruption, and mixed causes) is
     * preserved unchanged while native query errors keep their typed mapping.
     */
    const readonlyTransaction = <A, E, R>(
      handle: Handle<Version>,
      effect: Effect.Effect<
        A,
        E | IndexedDbQueryBuilder.IndexedDbQueryError,
        R
      >,
    ): Effect.Effect<A, E | ProjectionError, R> =>
      Effect.suspend<A, E | ProjectionError, R>(() => {
        let bodyEntered = false
        const transaction = handle.qb.withTransaction({
          tables,
          mode: "readonly",
        })(
          Effect.suspend(() => {
            bodyEntered = true
            return effect
          }),
        )
        return Effect.catchCause(
          transaction,
          (cause): Effect.Effect<never, E | ProjectionError> => {
            const reason = cause.reasons[0]
            if (
              !bodyEntered &&
              cause.reasons.length === 1 &&
              reason !== undefined &&
              Cause.isDieReason(reason) &&
              typeof DOMException !== "undefined" &&
              reason.defect instanceof DOMException &&
              reason.defect.name === "InvalidStateError"
            )
              return Effect.fail(projectionError("read", reason.defect))
            const hasQueryFailure = cause.reasons.some(
              (reason) =>
                Cause.isFailReason(reason) &&
                reason.error instanceof
                  IndexedDbQueryBuilder.IndexedDbQueryError,
            )
            if (!hasQueryFailure)
              return Effect.failCause(cause as Cause.Cause<E | ProjectionError>)
            return Effect.failCause(
              Cause.map(cause, (error): E | ProjectionError =>
                error instanceof IndexedDbQueryBuilder.IndexedDbQueryError
                  ? projectionError("read", error)
                  : (error as E),
              ),
            )
          },
        )
      })

    const readJournal = journal.entries.pipe(
      Effect.mapError((cause) => projectionError("journal-read", cause)),
    )

    const readControl = (
      handle: Handle<Version>,
    ): Effect.Effect<ControlSnapshot<Row>, ProjectionFailure> =>
      readonlyTransaction(
        handle,
        Effect.gen(function* () {
          const meta = yield* readMeta(
            controlQueryBuilder(handle.qb),
            namespace,
          )
          yield* requireNotNewerSchema(meta, domain.schemaVersion)
          const progress = yield* readProgress(
            controlQueryBuilder(handle.qb),
            namespace,
          )
          if (meta !== undefined)
            return { meta, progress, revision: meta.revision }
          const orphanRows = yield* domain.readRows(handle.qb, namespace)
          return { meta: undefined, progress, revision: 0, orphanRows }
        }),
      )

    const readRebuildControl = (
      handle: Handle<Version>,
    ): Effect.Effect<RebuildSnapshot, ProjectionFailure> =>
      readonlyTransaction(
        handle,
        Effect.gen(function* () {
          const meta = yield* readMeta(
            controlQueryBuilder(handle.qb),
            namespace,
          )
          yield* requireNotNewerSchema(meta, domain.schemaVersion)
          return { meta, revision: meta?.revision ?? 0 }
        }),
      )

    const validateApplySnapshot = (snapshot: ControlSnapshot<Row>) =>
      Effect.gen(function* () {
        yield* requireNotNewerSchema(snapshot.meta, domain.schemaVersion)
        if (snapshot.meta !== undefined) return
        const known = yield* Ref.get(knownRevision)
        if (
          known > 0 ||
          snapshot.progress.length > 0 ||
          snapshot.orphanRows.length > 0
        )
          return yield* new ProjectionRepairRequired({
            reason: "materialization",
          })
      })

    const prepareChanges = (
      handle: Handle<Version>,
      entries: ReadonlyArray<EventJournal.Entry>,
      journalEntries: ReadonlyArray<EventJournal.Entry>,
      mode: "persisted" | "empty",
    ): Effect.Effect<
      ReadonlyArray<ProjectionRowChange<Row>>,
      ProjectionFailure
    > =>
      Effect.gen(function* () {
        const staged = new Map<string, Row | undefined>()
        const conflictsForEntry = makeConflictLookup(
          journalEntries,
          entries.length,
        )
        const currentRow = (
          key: string,
        ): Effect.Effect<Row | undefined, ProjectionFailure> =>
          Effect.gen(function* () {
            if (staged.has(key)) return staged.get(key)
            if (mode === "empty") return undefined
            // Affected-row reads happen outside the write transaction,
            // protected by the revision captured in this attempt.
            return yield* domain.readRow(handle.qb, namespace, key)
          })
        for (const entry of entries) {
          const ops = yield* domain
            .prepare({
              storeId,
              entry,
              conflicts: conflictsForEntry(entry),
            })
            .pipe(Effect.provide(domainContext))
          for (const op of ops) {
            switch (op._tag) {
              case "set": {
                staged.set(domain.keyOf(op.row), op.row)
                break
              }
              case "remove": {
                staged.set(op.key, undefined)
                break
              }
              case "patch": {
                const current = yield* currentRow(op.key)
                // A patch never creates a row; a missing row stays a no-op.
                staged.set(
                  op.key,
                  current === undefined
                    ? undefined
                    : ({ ...current, ...op.fields } as Row),
                )
                break
              }
              case "modify": {
                const current = yield* currentRow(op.key)
                staged.set(op.key, op.reduce(current))
                break
              }
            }
          }
        }
        return Array.from(staged, ([key, row]) =>
          row === undefined
            ? ({ _tag: "delete", key } as const)
            : ({ _tag: "upsert", row } as const),
        )
      })

    const commit = (
      handle: Handle<Version>,
      snapshot: RebuildSnapshot,
      entries: ReadonlyArray<EventJournal.Entry>,
      changes: ReadonlyArray<ProjectionRowChange<Row>>,
      rebuilt: boolean,
      baseRevision = snapshot.revision,
      restore: <A, E, R>(
        effect: Effect.Effect<A, E, R>,
      ) => Effect.Effect<A, E, R>,
    ): Effect.Effect<number, ProjectionFailure | CasConflict> =>
      mapQueryFailure(
        rebuilt ? "rebuild" : "apply",
        handle.qb.withTransaction({ tables, mode: "readwrite" })(
          restore(
            Effect.gen(function* () {
              const meta = yield* readMeta(
                controlQueryBuilder(handle.qb),
                namespace,
              )
              // Neither apply nor explicit rebuild may downgrade semantic state.
              yield* requireNotNewerSchema(meta, domain.schemaVersion)
              // Revision CAS fences both operations against a newer peer.
              if ((meta?.revision ?? 0) !== snapshot.revision)
                return yield* new CasConflict()

              if (rebuilt) {
                yield* domain.clearRows(handle.qb, namespace)
                yield* progressTableOf(controlQueryBuilder(handle.qb))
                  .delete("byNamespace")
                  .equals(namespace)
              }
              if (changes.length > 0)
                yield* domain.writeRows(handle.qb, namespace, changes)
              if (entries.length > 0)
                yield* progressTableOf(
                  controlQueryBuilder(handle.qb),
                ).upsertAll([...progressRows(namespace, entries)])
              const nextRevision = baseRevision + 1
              yield* metaTableOf(controlQueryBuilder(handle.qb)).upsert({
                namespace,
                schemaVersion: domain.schemaVersion,
                revision: nextRevision,
              })
              return nextRevision
            }),
          ),
        ),
      )

    const commitAndPublish = (
      handle: Handle<Version>,
      snapshot: RebuildSnapshot,
      entries: ReadonlyArray<EventJournal.Entry>,
      changes: ReadonlyArray<ProjectionRowChange<Row>>,
      rebuilt: boolean,
      baseRevision = snapshot.revision,
    ) =>
      Effect.uninterruptibleMask((restore) =>
        commit(
          handle,
          snapshot,
          entries,
          changes,
          rebuilt,
          baseRevision,
          restore,
        ).pipe(
          Effect.tap((revision) =>
            Effect.gen(function* () {
              yield* Ref.set(knownRevision, revision)
              yield* Ref.set(health, { _tag: "Healthy" })
              yield* PubSub.publish(committed, undefined)
            }),
          ),
        ),
      )

    const retry = <A>(
      operation: "apply" | "rebuild",
      attempt: () => Effect.Effect<A, ProjectionFailure | CasConflict>,
    ): Effect.Effect<A, ProjectionFailure> =>
      attempt().pipe(
        Effect.retry({
          times: maxAttempts - 1,
          while: (error) => error instanceof CasConflict,
        }),
        Effect.catchTag("ProjectionCasConflict", () =>
          projectionError(
            operation,
            new Error("projection revision stayed contended"),
          ),
        ),
      )

    const applyAttempt = (handle: Handle<Version>) =>
      Effect.gen(function* () {
        const snapshot = yield* readControl(handle)
        const entries = yield* readJournal
        yield* validateApplySnapshot(snapshot)
        const ordered = sortJournal(entries)
        const journalIds = new Set(ordered.map((entry) => entry.idString))
        const lost = snapshot.progress.find(
          (row) => !journalIds.has(row.entryId),
        )
        if (lost !== undefined)
          return yield* new ProjectionRepairRequired({
            reason: "progress-unknown",
          })
        if (
          snapshot.meta !== undefined &&
          snapshot.meta.schemaVersion < domain.schemaVersion
        ) {
          return yield* rebuildAttempt(handle, { snapshot, entries })
        }
        const applied = new Set(snapshot.progress.map((row) => row.entryId))
        const relevant = ordered.filter(domain.isRelevant)
        const missing = relevant.filter((entry) => !applied.has(entry.idString))
        if (missing.length === 0 && snapshot.meta !== undefined)
          return {
            revision: snapshot.revision,
            appliedEntries: 0,
            changedRows: 0,
            rebuilt: false,
          }
        // Even an entry that resolves to no row callback still advances durable
        // progress and the revision; it must never be replayed.
        const changes = yield* prepareChanges(
          handle,
          missing,
          ordered,
          "persisted",
        )
        const revision = yield* commitAndPublish(
          handle,
          snapshot,
          missing,
          changes,
          false,
        )
        return {
          revision,
          appliedEntries: missing.length,
          changedRows: changes.length,
          rebuilt: false,
        }
      })

    const rebuildAttempt = (
      handle: Handle<Version>,
      prepared?: PreparedRebuild,
    ) =>
      Effect.gen(function* () {
        const pair =
          prepared ??
          ({
            snapshot: yield* readRebuildControl(handle),
            entries: yield* readJournal,
          } satisfies PreparedRebuild)
        const { snapshot, entries } = pair
        const ordered = sortJournal(entries)
        const relevant = ordered.filter(domain.isRelevant)
        const changes = yield* prepareChanges(
          handle,
          relevant,
          ordered,
          "empty",
        )
        // If this instance already observed a durable revision but the meta row
        // was lost, the explicit rebuild must not restart the fence at 1.
        const known = yield* Ref.get(knownRevision)
        const revision = yield* commitAndPublish(
          handle,
          snapshot,
          relevant,
          changes,
          true,
          Math.max(snapshot.revision, known),
        )
        return {
          revision,
          appliedEntries: relevant.length,
          changedRows: changes.length,
          rebuilt: true,
        }
      })

    const noteFailure = <A, E extends ProjectionFailure, R2>(
      effect: Effect.Effect<A, E, R2>,
    ): Effect.Effect<A, E, R2> =>
      effect.pipe(
        Effect.tapError((error) =>
          error instanceof ProjectionRepairRequired
            ? Ref.set(health, {
                _tag: "Repair",
                reason: error.reason,
              })
            : Effect.void,
        ),
      )

    const complete = (result: MaterializationResult) =>
      Effect.gen(function* () {
        yield* Ref.set(knownRevision, Math.max(result.revision, 0))
        yield* Ref.set(health, { _tag: "Healthy" })
        // A warm no-op does not commit or publish.
        return result
      })

    const materialize = (
      operation: "apply" | "rebuild",
      attempt: (
        handle: Handle<Version>,
      ) => Effect.Effect<
        MaterializationResult,
        ProjectionFailure | CasConflict
      >,
    ): Effect.Effect<MaterializationResult, ProjectionFailure> =>
      permit
        .withPermit(
          noteFailure(
            journal.withLock(storeId)(
              retry(operation, () => owner.use(attempt)).pipe(
                Effect.tap(complete),
                Effect.tap((result) =>
                  Effect.annotateCurrentSpan({
                    appliedEntries: result.appliedEntries,
                    changedRows: result.changedRows,
                    rebuilt: result.rebuilt,
                    revision: result.revision,
                  }),
                ),
              ),
            ),
          ),
        )
        .pipe(
          Effect.withSpan(`projection.${operation}`, {
            attributes: {
              operation,
              schemaVersion: domain.schemaVersion,
            },
          }),
        )

    const apply = materialize("apply", applyAttempt)
    const rebuild = materialize("rebuild", rebuildAttempt)

    const readValidated = <A>(
      read: (
        handle: Handle<Version>,
      ) => Effect.Effect<
        A,
        ProjectionError | IndexedDbQueryBuilder.IndexedDbQueryError
      >,
    ): Effect.Effect<A, ProjectionFailure> =>
      permit.withPermit(
        owner.use((handle) =>
          readonlyTransaction(
            handle,
            Effect.gen(function* () {
              const current = yield* Ref.get(health)
              if (current._tag === "Repair")
                return yield* new ProjectionRepairRequired({
                  reason: current.reason,
                })
              const meta = yield* readMeta(
                controlQueryBuilder(handle.qb),
                namespace,
              )
              yield* requireCurrentSchema(meta, domain.schemaVersion)
              const known = yield* Ref.get(knownRevision)
              if (meta === undefined)
                return yield* new ProjectionRepairRequired({
                  reason: "materialization",
                })
              if (meta.revision < known)
                return yield* new ProjectionRepairRequired({
                  reason: "materialization",
                })
              const value = yield* read(handle)
              yield* Ref.set(knownRevision, meta.revision)
              return value
            }),
          ),
        ),
      )

    return {
      changes: Stream.fromPubSub(committed),
      apply,
      rebuild,
      all: readValidated((handle) => domain.readRows(handle.qb, namespace)),
      get: (key) =>
        readValidated((handle) => domain.readRow(handle.qb, namespace, key)),
    }
  })
