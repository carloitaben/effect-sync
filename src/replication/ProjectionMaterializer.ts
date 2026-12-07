import {
  IndexedDbQueryBuilder,
  IndexedDbTable,
  type IndexedDbVersion,
} from "@effect/platform-browser"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal, type EventLogMessage } from "effect/eventlog"
import * as PubSub from "effect/PubSub"
import * as Ref from "effect/Ref"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import type {
  AccountProjection,
  Handle,
  SessionError,
} from "./AccountProjection.ts"
import {
  type AccountProjectionVersion,
  ProjectionMetaTable,
  ProjectionProgressTable,
  type ProjectionMetaRow,
  type ProjectionProgressRow,
} from "./AccountProjectionSchema.ts"
import { conflictsFor } from "./JournalReplay.ts"

/**
 * Materialization is bound to the whole account projection version, which is
 * the single place additive tables are declared. A caller cannot supply a
 * version without the control tables, so no runtime table lookup can miss.
 */
type AccountVersion = typeof AccountProjectionVersion
type AccountTable = IndexedDbTable.TableName<
  IndexedDbVersion.Tables<AccountVersion>
>
type AccountQueryBuilder =
  IndexedDbQueryBuilder.IndexedDbQueryBuilder<AccountVersion>

/** The durable work a materializer can fail while doing. */
export type ProjectionOperation =
  | "journal-read"
  | "prepare"
  | "read"
  | "apply"
  | "rebuild"

/**
 * A storage, decoding, or transaction failure. The durable journal is never
 * rolled back because projection materialization failed.
 */
export class ProjectionError extends Data.TaggedError("ProjectionError")<{
  readonly operation: ProjectionOperation
  readonly cause: unknown
}> {
  override readonly message = `projection ${this.operation} failed`
}

export type ProjectionRepairReason =
  | "schema-version"
  | "progress-unknown"
  | "materialization"

/**
 * The persisted projection no longer agrees with the durable journal or its
 * expected content schema. Callers must invoke the explicit local rebuild;
 * normal reads, applies, and no-op hints never repair this silently.
 */
export class ProjectionRepairRequired extends Data.TaggedError(
  "ProjectionRepairRequired",
)<{
  readonly reason: ProjectionRepairReason
}> {
  override readonly message = `projection ${this.reason} requires an explicit local rebuild; the durable journal remains authoritative`
}

/** A reset fence exists, so reads and derived materialization are blocked. */
export class ProjectionResetPending extends Data.TaggedError(
  "ProjectionResetPending",
)<{}> {
  override readonly message =
    "projection reset is pending; reads, applies, and derived rebuilds are blocked until the reset completes"
}

/** A static account/resource binding was wired to the wrong native namespace. */
export class ProjectionBindingError extends Data.TaggedError(
  "ProjectionBindingError",
)<{
  readonly storeId: string
  readonly account: string
}> {
  override readonly message = `projection namespace ${this.storeId} is not bound to account ${this.account}`
}

export type ProjectionFailure =
  | ProjectionError
  | ProjectionRepairRequired
  | ProjectionResetPending
  | SessionError

class CasConflict extends Data.TaggedError("ProjectionCasConflict")<{}> {}

type Health =
  | { readonly _tag: "Healthy" }
  | { readonly _tag: "Repair"; readonly reason: ProjectionRepairReason }
  | { readonly _tag: "ResetPending" }

/** One resolved row operation produced by a domain's native EventRow adapter. */
export type ProjectionRowOp<Row> =
  | { readonly _tag: "set"; readonly row: Row }
  | {
      readonly _tag: "patch"
      readonly key: string
      readonly fields: Partial<Row>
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
export interface ProjectionDomain<Row> {
  readonly schemaVersion: number
  readonly table: AccountTable
  readonly isRelevant: (entry: EventJournal.Entry) => boolean
  readonly keyOf: (row: Row) => string
  readonly prepare: (options: {
    readonly storeId: EventLogMessage.StoreId
    readonly entry: EventJournal.Entry
    readonly conflicts: ReadonlyArray<EventJournal.Entry>
  }) => Effect.Effect<ReadonlyArray<ProjectionRowOp<Row>>, ProjectionError>
  readonly readRows: (
    qb: AccountQueryBuilder,
    namespace: string,
  ) => Effect.Effect<ReadonlyArray<Row>, ProjectionError>
  readonly readRow: (
    qb: AccountQueryBuilder,
    namespace: string,
    key: string,
  ) => Effect.Effect<Row | undefined, ProjectionError>
  readonly clearRows: (
    qb: AccountQueryBuilder,
    namespace: string,
  ) => Effect.Effect<void, ProjectionError>
  readonly writeRows: (
    qb: AccountQueryBuilder,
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

const maxAttempts = 4

const projectionError = (
  operation: ProjectionOperation,
  cause: unknown,
): ProjectionError => new ProjectionError({ operation, cause })

const metaTableOf = (qb: AccountQueryBuilder) =>
  qb.from(ProjectionMetaTable.tableName)

const progressTableOf = (qb: AccountQueryBuilder) =>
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
  qb: AccountQueryBuilder,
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
  qb: AccountQueryBuilder,
  namespace: string,
): Effect.Effect<
  ReadonlyArray<ProjectionProgressRow>,
  IndexedDbQueryBuilder.IndexedDbQueryError
> => progressTableOf(qb).select("byNamespace").equals(namespace)

const readProgressCount = (
  qb: AccountQueryBuilder,
  namespace: string,
): Effect.Effect<number, IndexedDbQueryBuilder.IndexedDbQueryError> =>
  progressTableOf(qb).count("byNamespace").equals(namespace)

const resetGate = (meta: ProjectionMetaRow | undefined) =>
  meta?.resetPending === true
    ? Effect.fail(new ProjectionResetPending())
    : Effect.void

const requireSchema = (
  meta: ProjectionMetaRow | undefined,
  schemaVersion: number,
) =>
  meta !== undefined && meta.schemaVersion !== schemaVersion
    ? Effect.fail(new ProjectionRepairRequired({ reason: "schema-version" }))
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
export const makeProjectionMaterializer = <Row>(options: {
  readonly account: string
  readonly owner: AccountProjection<AccountVersion>
  readonly journal: EventJournal.EventJournal["Service"]
  readonly storeId: EventLogMessage.StoreId
  readonly resource: {
    readonly parse: (storeId: string) => string | undefined
  }
  readonly domain: ProjectionDomain<Row>
}): Effect.Effect<ProjectionMaterializer<Row>, ProjectionBindingError> =>
  Effect.gen(function* () {
    const namespace = String(options.storeId)
    if (options.resource.parse(namespace) !== options.account)
      return yield* new ProjectionBindingError({
        storeId: namespace,
        account: options.account,
      })

    const { owner, journal, domain, storeId } = options
    const permit = yield* Semaphore.make(1)
    const knownRevision = yield* Ref.make(0)
    const health = yield* Ref.make<Health>({ _tag: "Healthy" })
    const committed = yield* PubSub.unbounded<void>()
    const tables = [
      domain.table,
      ProjectionMetaTable.tableName,
      ProjectionProgressTable.tableName,
    ] as const

    const readJournal = journal.entries.pipe(
      Effect.mapError((cause) => projectionError("journal-read", cause)),
    )

    const readControl = (
      handle: Handle<AccountVersion>,
    ): Effect.Effect<ControlSnapshot<Row>, ProjectionFailure> =>
      mapQueryFailure(
        "read",
        handle.qb.withTransaction({ tables, mode: "readonly" })(
          Effect.gen(function* () {
            const meta = yield* readMeta(handle.qb, namespace)
            const progress = yield* readProgress(handle.qb, namespace)
            if (meta !== undefined)
              return { meta, progress, revision: meta.revision }
            const orphanRows = yield* domain.readRows(handle.qb, namespace)
            return { meta: undefined, progress, revision: 0, orphanRows }
          }),
        ),
      )

    const validateApplySnapshot = (snapshot: ControlSnapshot<Row>) =>
      Effect.gen(function* () {
        yield* resetGate(snapshot.meta)
        yield* requireSchema(snapshot.meta, domain.schemaVersion)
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
      handle: Handle<AccountVersion>,
      entries: ReadonlyArray<EventJournal.Entry>,
      journalEntries: ReadonlyArray<EventJournal.Entry>,
      mode: "persisted" | "empty",
    ): Effect.Effect<
      ReadonlyArray<ProjectionRowChange<Row>>,
      ProjectionFailure
    > =>
      Effect.gen(function* () {
        const staged = new Map<string, Row | undefined>()
        for (const entry of entries) {
          const ops = yield* domain.prepare({
            storeId,
            entry,
            conflicts: conflictsFor(journalEntries, entry),
          })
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
                let current: Row | undefined
                if (staged.has(op.key)) {
                  current = staged.get(op.key)
                } else if (mode === "empty") {
                  current = undefined
                } else {
                  // Affected-row reads happen outside the write transaction,
                  // protected by the revision captured in this attempt.
                  current = yield* domain.readRow(handle.qb, namespace, op.key)
                }
                // A patch never creates a row; a missing row stays a no-op.
                staged.set(
                  op.key,
                  current === undefined
                    ? undefined
                    : ({ ...current, ...op.fields } as Row),
                )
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
      handle: Handle<AccountVersion>,
      snapshot: ControlSnapshot<Row>,
      entries: ReadonlyArray<EventJournal.Entry>,
      changes: ReadonlyArray<ProjectionRowChange<Row>>,
      rebuilt: boolean,
      baseRevision = snapshot.revision,
    ): Effect.Effect<number, ProjectionFailure | CasConflict> =>
      mapQueryFailure(
        rebuilt ? "rebuild" : "apply",
        handle.qb.withTransaction({ tables, mode: "readwrite" })(
          Effect.gen(function* () {
            const meta = yield* readMeta(handle.qb, namespace)
            yield* resetGate(meta)
            // An explicit rebuild is the repair for a content-schema mismatch.
            if (!rebuilt) yield* requireSchema(meta, domain.schemaVersion)
            if (
              (meta?.revision ?? 0) !== snapshot.revision ||
              (meta?.resetEpoch ?? 0) !== (snapshot.meta?.resetEpoch ?? 0)
            )
              return yield* new CasConflict()

            if (rebuilt) {
              yield* domain.clearRows(handle.qb, namespace)
              yield* progressTableOf(handle.qb)
                .delete("byNamespace")
                .equals(namespace)
            }
            if (changes.length > 0)
              yield* domain.writeRows(handle.qb, namespace, changes)
            if (entries.length > 0)
              yield* progressTableOf(handle.qb).upsertAll([
                ...progressRows(namespace, entries),
              ])
            const nextRevision = baseRevision + 1
            yield* metaTableOf(handle.qb).upsert({
              namespace,
              schemaVersion: domain.schemaVersion,
              revision: nextRevision,
              resetEpoch: meta?.resetEpoch ?? 0,
              resetPending: false,
            })
            return nextRevision
          }),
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

    const applyAttempt = (handle: Handle<AccountVersion>) =>
      Effect.gen(function* () {
        const snapshot = yield* readControl(handle)
        yield* validateApplySnapshot(snapshot)
        const entries = yield* readJournal
        const ordered = sortJournal(entries)
        const journalIds = new Set(ordered.map((entry) => entry.idString))
        const lost = snapshot.progress.find(
          (row) => !journalIds.has(row.entryId),
        )
        if (lost !== undefined)
          return yield* new ProjectionRepairRequired({
            reason: "progress-unknown",
          })
        const applied = new Set(snapshot.progress.map((row) => row.entryId))
        const relevant = ordered.filter(domain.isRelevant)
        const missing = relevant.filter((entry) => !applied.has(entry.idString))
        if (missing.length === 0)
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
        const revision = yield* commit(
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

    const rebuildAttempt = (handle: Handle<AccountVersion>) =>
      Effect.gen(function* () {
        const snapshot = yield* readControl(handle)
        yield* resetGate(snapshot.meta)
        const entries = yield* readJournal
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
        const revision = yield* commit(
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

    const noteFailure = <A, E extends ProjectionFailure, R>(
      effect: Effect.Effect<A, E, R>,
    ): Effect.Effect<A, E, R> =>
      effect.pipe(
        Effect.tapError((error) =>
          error instanceof ProjectionRepairRequired
            ? Ref.set(health, {
                _tag: "Repair",
                reason: error.reason,
              })
            : error instanceof ProjectionResetPending
              ? Ref.set(health, { _tag: "ResetPending" })
              : Effect.void,
        ),
      )

    const complete = (result: MaterializationResult) =>
      Effect.gen(function* () {
        yield* Ref.set(knownRevision, Math.max(result.revision, 0))
        yield* Ref.set(health, { _tag: "Healthy" })
        // A missing-empty apply is not a commit and publishes nothing.
        if (result.rebuilt || result.appliedEntries > 0)
          yield* PubSub.publish(committed, undefined)
        return result
      })

    const materialize = (
      operation: "apply" | "rebuild",
      attempt: (
        handle: Handle<AccountVersion>,
      ) => Effect.Effect<
        MaterializationResult,
        ProjectionFailure | CasConflict
      >,
    ): Effect.Effect<MaterializationResult, ProjectionFailure> =>
      permit.withPermit(
        noteFailure(
          journal.withLock(storeId)(
            retry(operation, () => owner.use(attempt)).pipe(
              Effect.tap(complete),
            ),
          ),
        ),
      )

    const apply = materialize("apply", applyAttempt)
    const rebuild = materialize("rebuild", rebuildAttempt)

    const readValidated = <A>(
      read: (
        handle: Handle<AccountVersion>,
      ) => Effect.Effect<
        A,
        ProjectionError | IndexedDbQueryBuilder.IndexedDbQueryError
      >,
      present: (value: A) => boolean,
    ): Effect.Effect<A, ProjectionFailure> =>
      noteFailure(
        permit.withPermit(
          owner.use((handle) =>
            mapQueryFailure(
              "read",
              handle.qb.withTransaction({ tables, mode: "readonly" })(
                Effect.gen(function* () {
                  const current = yield* Ref.get(health)
                  if (current._tag === "Repair")
                    return yield* new ProjectionRepairRequired({
                      reason: current.reason,
                    })
                  if (current._tag === "ResetPending")
                    return yield* new ProjectionResetPending()
                  const meta = yield* readMeta(handle.qb, namespace)
                  yield* resetGate(meta)
                  yield* requireSchema(meta, domain.schemaVersion)
                  const known = yield* Ref.get(knownRevision)
                  if (meta === undefined && known > 0)
                    return yield* new ProjectionRepairRequired({
                      reason: "materialization",
                    })
                  if (meta !== undefined && meta.revision < known)
                    return yield* new ProjectionRepairRequired({
                      reason: "materialization",
                    })
                  const progressCount = yield* readProgressCount(
                    handle.qb,
                    namespace,
                  )
                  if (meta === undefined && progressCount > 0)
                    return yield* new ProjectionRepairRequired({
                      reason: "materialization",
                    })
                  const value = yield* read(handle)
                  if (meta === undefined && present(value))
                    return yield* new ProjectionRepairRequired({
                      reason: "materialization",
                    })
                  if (meta !== undefined)
                    yield* Ref.set(knownRevision, meta.revision)
                  return value
                }),
              ),
            ),
          ),
        ),
      )

    return {
      changes: Stream.fromPubSub(committed),
      apply,
      rebuild,
      all: readValidated(
        (handle) => domain.readRows(handle.qb, namespace),
        (rows) => rows.length > 0,
      ),
      get: (key) =>
        readValidated(
          (handle) => domain.readRow(handle.qb, namespace, key),
          (row) => row !== undefined,
        ),
    }
  })
