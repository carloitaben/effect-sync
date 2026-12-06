import {
  type IndexedDb,
  IndexedDbDatabase,
  IndexedDbQueryBuilder,
  IndexedDbTable,
  type IndexedDbVersion,
} from "@effect/platform-browser"
import * as Cause from "effect/Cause"
import * as Clock from "effect/Clock"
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
import {
  PROJECTION_RESET_PHASES,
  ProjectionResetPending,
  ProjectionWriteGate,
  type ProjectionResetPhase,
} from "./ProjectionGate.ts"

export {
  ProjectionResetPending,
  ProjectionWriteGate,
} from "./ProjectionGate.ts"

type TableName<Version extends IndexedDbVersion.AnyWithProps> =
  IndexedDbTable.TableName<IndexedDbVersion.Tables<Version>>

/**
 * Shared durable materialization progress. One row per applied entry per
 * resource namespace keeps exact applied ids. `event` and `primaryKey` are
 * retained for diagnostics only; a lost id is never treated as compaction.
 *
 * The ledger assumes the authoritative journal keeps entries immutable and
 * unique by id. The public journal API dedups an imported id, but a direct
 * IndexedDB rewrite of an existing entry's payload under the same id is outside
 * that contract and would not be detected here. Never treat max EventId as a
 * missing-event cursor.
 */
export const ProgressTable = IndexedDbTable.make({
  name: "projection-progress",
  schema: Schema.Struct({
    namespace: Schema.String,
    entryId: Schema.String,
    event: Schema.String,
    primaryKey: Schema.String,
    appliedAt: Schema.Finite,
  }),
  keyPath: ["namespace", "entryId"],
  indexes: {
    byNamespace: "namespace",
  },
})

/**
 * One durable identity row per resource. `generation` is an opaque token that
 * is regenerated on every explicit derived rebuild; `binding` pins the row to
 * one account-scoped database/resource pair. `rowCount`/`rowDigest` let a
 * startup detect derived rows that were deleted or corrupted behind the
 * ledger's back, instead of trusting a ledger that no longer matches its rows.
 */
export const ProjectionMetaTable = IndexedDbTable.make({
  name: "projection-meta",
  schema: Schema.Struct({
    namespace: Schema.String,
    binding: Schema.String,
    generation: Schema.String,
    schemaVersion: Schema.Finite,
    rowCount: Schema.Finite,
    rowDigest: Schema.String,
    updatedAt: Schema.Finite,
  }),
  keyPath: "namespace",
})

/**
 * Additive control row for the fence-first reset protocol. The fence txn is the
 * first durable write: it clears this resource's derived rows and ledger and
 * records `needs-request`, so every reader/materializer is fenced before any
 * localStorage marker exists. `requested` is the CAS-advanced intent written
 * after the marker request succeeds. `namespace`/`binding`/`token` are required
 * in both phases; there are no optional phase fields.
 */
export const ProjectionResetTable = IndexedDbTable.make({
  name: "projection-reset",
  schema: Schema.Struct({
    phase: Schema.Literals(PROJECTION_RESET_PHASES),
    namespace: Schema.String,
    binding: Schema.String,
    token: Schema.String,
    /** When the fence transaction first wrote this row. */
    requestedAt: Schema.Finite,
    /** When the current phase was written (fence or CAS advance). */
    phaseAt: Schema.Finite,
  }),
  keyPath: "namespace",
})

export type ProjectionResetRow = Schema.Schema.Type<
  typeof ProjectionResetTable.tableSchema
>

export type ProjectionOperation =
  | "open"
  | "journal"
  | "apply"
  | "transaction"
  | "read"
  | "invalidate"
  | "loop"
  | "cas"
  | "integrity"
  | "reset"

export class ProjectionError extends Data.TaggedError("ProjectionError")<{
  readonly operation: ProjectionOperation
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

/**
 * Explicitly recoverable states. Every `L \ J` on a readable ledger is
 * `authorityLoss`; there is no local physical journal pruning, so a newer
 * same-row event does not explain a missing retained entry. `authorityUnknown`
 * means the ledger itself is unreadable, so authority cannot be established.
 * `identityUnreadable` means the meta row is unreadable, so the binding cannot
 * be verified. None of these states is cleared implicitly: an authorized
 * `reset` is the explicit recovery path, and arbitrary ledger/meta corruption
 * still fails closed and is preserved. `bindingMismatch` means the same physical
 * database was reused for a different account/resource binding.
 */
export type ProjectionBlockedReason =
  | {
      readonly _tag: "authorityLoss"
      readonly missing: ReadonlyArray<string>
    }
  | { readonly _tag: "authorityUnknown" }
  | { readonly _tag: "identityUnreadable" }
  | { readonly _tag: "bindingMismatch" }
  | {
      /** A durable reset fence/phase exists; reads and local writes fail closed. */
      readonly _tag: "resetPending"
      /**
       * `unfenced` is a marker with no durable phase row (the legacy raw
       * schedule path). The read path reports it when only the marker is
       * visible; a status driven by reconcile may carry the durable phase.
       * Reads fail closed but the projection cannot prove it was fenced.
       */
      readonly phase: ProjectionResetPhase | "unfenced"
    }
  | { readonly _tag: "resetUnreadable" }

export class ProjectionBlocked extends Data.TaggedError("ProjectionBlocked")<{
  readonly reason: ProjectionBlockedReason
}> {
  override readonly message = `projection blocked: ${this.reason._tag}`
}

/** Reset needs the platform discard-marker transport, which only the persistent layer supplies. */
export class ProjectionResetUnavailable extends Data.TaggedError(
  "ProjectionResetUnavailable",
)<{
  readonly reason: "gate"
}> {
  override readonly message = "projection reset gate is not configured"
}

export type ProjectionStatus =
  | { readonly _tag: "idle" }
  | {
      readonly _tag: "ready"
      /** Entries returned by the most recent full journal scan. */
      readonly journalEntries: number
      /** Entries applied by this service instance, including rebuilds. */
      readonly appliedEntries: number
      /** Full journal scans performed, including no-op scans. */
      readonly journalScans: number
    }
  | { readonly _tag: "failed"; readonly error: ProjectionError }
  | {
      readonly _tag: "blocked"
      readonly reason: ProjectionBlockedReason
      readonly journalEntries: number
      readonly journalScans: number
    }

export type ReactivityKeys =
  | ReadonlyArray<unknown>
  | Record<string, ReadonlyArray<unknown>>

export interface ProjectionResolveInput {
  readonly storeId: EventLogMessage.StoreId
  readonly entry: EventJournal.Entry
  readonly conflicts: ReadonlyArray<EventJournal.Entry>
}

/** Aggregate of the derived rows. Domains choose a canonical, order-free form. */
export interface ProjectionIntegrity {
  readonly rowCount: number
  readonly rowDigest: string
}

/**
 * Declared support note: only native `EventRow.compaction` retained history is
 * supported. Compaction affects incoming/server backlog and cold views; the
 * local journal is append-only. Physical local pruning/replacement is not
 * supported and is blocked as authority loss, not classified as compaction.
 */

/**
 * Structural slice of an `IndexedDbSchema` used by the seam. A migration chain
 * (`make(...).add(...)`) is assignable, so P02 caches can upgrade natively.
 */
export interface ProjectionSchema<
  Version extends IndexedDbVersion.AnyWithProps,
> {
  readonly layer: (
    databaseName: string,
  ) => Layer.Layer<
    IndexedDbDatabase.IndexedDbDatabase,
    IndexedDbDatabase.IndexedDbDatabaseError,
    IndexedDb.IndexedDb
  >
  readonly getQueryBuilder: Effect.Effect<
    IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
    never,
    IndexedDbDatabase.IndexedDbDatabase
  >
}

/**
 * The domain-specific half of a persistent projection: the table/version
 * definition plus decode/resolve, IDB-only write, read, and row integrity.
 *
 * Infrastructure below owns startup, the journal scan, progress, identity,
 * transactions, invalidation, status, and recovery retries. `prepare` runs
 * before the projection transaction so schema decoding and native EventRow
 * conflict resolution never sit between IndexedDB requests. `write` and
 * `integrity` run inside the transaction and must issue only schema-backed
 * IndexedDB request chains with purely synchronous post-processing.
 */
export interface ProjectionDomain<
  Version extends IndexedDbVersion.AnyWithProps,
  Row,
  Prepared,
> {
  /**
   * Must declare every control table this engine uses: `ProgressTable`,
   * `ProjectionMetaTable`, and `ProjectionResetTable`, plus the domain tables.
   */
  readonly schema: ProjectionSchema<Version>
  /** Bumped when derived rows/ledger need a rebuild. Persisted in meta. */
  readonly schemaVersion: number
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
  /**
   * Aggregate of every persisted field that affects a row. It detects derived
   * rows deleted or corrupted behind the ledger's back. It is a heuristic for
   * derived-state repair, never an authority or compaction-equivalence proof.
   */
  readonly integrity: (
    qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
  ) => Effect.Effect<ProjectionIntegrity, ProjectionError>
  readonly reactivityKeys: (
    entries: ReadonlyArray<EventJournal.Entry>,
  ) => ReactivityKeys
}

export interface ProjectionOptions {
  /** Account-scoped physical database for materialized rows and progress. */
  readonly database: string
  /** Physical journal database name, used for hints and the store lock. */
  readonly journalDatabase: string
  /** Resource store identity; also namespaces progress rows (no separate option). */
  readonly storeId: EventLogMessage.StoreId
  readonly indexedDb: Layer.Layer<IndexedDb.IndexedDb>
  readonly journal: (
    database: string,
  ) => Layer.Layer<EventJournal.EventJournal, unknown>
  /**
   * Existing scheduled-discard marker transport. The persistent experimental
   * layer supplies it. Without it, `reset` fails closed and any durable reset
   * row blocks completion: marker evidence is `unavailable`, never inferred as
   * absent. Reset-free projections remain fully usable without a gate.
   */
  readonly resetGate?: ProjectionResetGate | undefined
}

/** Durable-intent outcome. The journal is never deleted by the projection. */
export type ProjectionResetOutcome = {
  readonly _tag: "pending"
  readonly phase: ProjectionResetPhase
}

/**
 * The marker half of the existing discard protocol. It is the same localStorage
 * key `discardIfScheduled` consumes; this seam never deletes the journal.
 */
export interface ProjectionResetGate {
  /** Idempotently publish the scheduled-discard marker. */
  readonly request: Effect.Effect<void, ProjectionError>
  /** Whether the marker is currently present. */
  readonly scheduled: Effect.Effect<boolean, ProjectionError>
}

export interface ProjectionService<Row> {
  /** Current materialized rows. Dies when unhealthy, blocked, or reset-pending. */
  readonly read: Effect.Effect<ReadonlyArray<Row>>
  /** Emits after a durable projection commit. */
  readonly changes: Stream.Stream<void>
  /** Emits materialization status changes, including failures. */
  readonly statusChanges: Stream.Stream<ProjectionStatus>
  /** Emits only when the health tag changes (idle/ready/failed/blocked). */
  readonly healthChanges: Stream.Stream<void>
  readonly status: Effect.Effect<ProjectionStatus>
  /** Deterministically catch up. Never fails; failures become observable status. */
  readonly reconcile: Effect.Effect<void>
  /** Start the hint loop and projection connection if they are not open yet. */
  readonly started: Effect.Effect<void>
  /**
   * Fence-first reset: atomic rows+ledger clear and `needs-request`, then the
   * marker and CAS advance to `requested`. Success is a durable pending intent,
   * not a deleted journal. The journal itself is never deleted by this seam.
   */
  readonly reset: Effect.Effect<
    ProjectionResetOutcome,
    ProjectionError | ProjectionBlocked | ProjectionResetUnavailable
  >
}

interface Opened<Version extends IndexedDbVersion.AnyWithProps> {
  readonly qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>
  readonly journal: EventJournal.EventJournal["Service"]
  readonly reactivity: {
    readonly invalidate: (keys: ReactivityKeys) => Effect.Effect<void>
  }
}

interface LedgerRow {
  readonly namespace: string
  readonly entryId: string
  readonly event: string
  readonly primaryKey: string
  readonly appliedAt: number
}

interface MetaRow {
  readonly namespace: string
  readonly binding: string
  readonly generation: string
  readonly schemaVersion: number
  readonly rowCount: number
  readonly rowDigest: string
  readonly updatedAt: number
}

/**
 * Independently readable components. A decode failure marks only that part
 * unreadable; other parts stay available for the authority check.
 */
type Component<A> =
  | { readonly _tag: "ok"; readonly value: A }
  | { readonly _tag: "unreadable" }

interface Snapshot {
  readonly meta: Component<MetaRow | undefined>
  readonly ledger: Component<ReadonlyArray<LedgerRow>>
  readonly integrity: Component<ProjectionIntegrity>
  readonly reset: Component<ProjectionResetRow | undefined>
}

type Plan =
  | { readonly _tag: "noop"; readonly initializeMeta: boolean }
  | {
      readonly _tag: "apply"
      readonly pending: ReadonlyArray<EventJournal.Entry>
    }
  | {
      readonly _tag: "rebuild"
      readonly relevant: ReadonlyArray<EventJournal.Entry>
    }
  | { readonly _tag: "blocked"; readonly reason: ProjectionBlockedReason }

class CasConflict extends Data.TaggedError("ProjectionCasConflict")<{}> {}

/** Normalize any readwrite-transaction failure to a typed projection error. */
const transactionError = (cause: unknown): ProjectionError | CasConflict =>
  cause instanceof CasConflict
    ? cause
    : cause instanceof ProjectionError
      ? cause
      : new ProjectionError({ operation: "transaction", cause })

const progressOf = <Version extends IndexedDbVersion.AnyWithProps>(
  qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
) =>
  // Progress is shared across domains; the concrete Version must include it.
  qb.from(
    ProgressTable.tableName as TableName<Version>,
  ) as unknown as IndexedDbQueryBuilder.IndexedDbQuery.From<
    typeof ProgressTable
  >

const metaOf = <Version extends IndexedDbVersion.AnyWithProps>(
  qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
) =>
  qb.from(
    ProjectionMetaTable.tableName as TableName<Version>,
  ) as unknown as IndexedDbQueryBuilder.IndexedDbQuery.From<
    typeof ProjectionMetaTable
  >

const resetOf = <Version extends IndexedDbVersion.AnyWithProps>(
  qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
) =>
  qb.from(
    ProjectionResetTable.tableName as TableName<Version>,
  ) as unknown as IndexedDbQueryBuilder.IndexedDbQuery.From<
    typeof ProjectionResetTable
  >

/**
 * Canonical aggregate for a row set. Domains must pass every persisted field
 * that affects the row, not just the key; otherwise two different rows can
 * share an aggregate. Length prefixes make the encoding unambiguous even when
 * values contain separators. This is a collision-prone heuristic for detecting
 * deleted/corrupted derived rows, not a proof and not tamper protection.
 */
export const digestRows = (
  rows: Iterable<ReadonlyArray<string | number>>,
): string => {
  const values = Array.from(rows, (tuple) =>
    tuple.map((value) => `${String(value).length}:${String(value)}`).join(""),
  ).sort()
  let first = 0x811c9dc5
  let second = 0x9e3779b9
  for (const value of values) {
    for (let i = 0; i < value.length; i++) {
      const code = value.charCodeAt(i)
      first ^= code
      first = Math.imul(first, 0x01000193)
      second ^= code
      second = Math.imul(second, 0x85ebca6b)
      second ^= second >>> 13
    }
  }
  const hex = (value: number) => (value >>> 0).toString(16).padStart(8, "0")
  return `${hex(first)}${hex(second)}:${values.length}`
}

/** Stable, non-secret account/resource binding persisted in meta. */
export const bindingToken = (options: {
  readonly database: string
  readonly journalDatabase: string
  readonly storeId: EventLogMessage.StoreId
}): string =>
  JSON.stringify([options.database, options.journalDatabase, options.storeId])

const randomToken = (): string => {
  const crypto = globalThis.crypto
  if (crypto?.randomUUID !== undefined) return crypto.randomUUID()
  const bytes = new Uint8Array(16)
  if (crypto?.getRandomValues !== undefined) {
    crypto.getRandomValues(bytes)
  } else {
    for (let i = 0; i < bytes.length; i++) {
      bytes[i] = Math.floor(Math.random() * 256)
    }
  }
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join(
    "",
  )
}

const errorOf = (exit: Exit.Exit<unknown, unknown>): unknown => {
  if (Exit.isSuccess(exit)) return undefined
  const found = Cause.findErrorOption(exit.cause)
  return found._tag === "Some" ? found.value : exit.cause
}

const isDecodeError = (error: unknown): boolean => {
  if (error instanceof IndexedDbQueryBuilder.IndexedDbQueryError) {
    return error.reason === "DecodeError"
  }
  return error instanceof ProjectionError ? isDecodeError(error.cause) : false
}

// UUID v7 entry ids are canonical lowercase hex, so their strings compare in
// the same order as their bytes.
const entryIdStringOrder = (a: string, b: string): number =>
  a < b ? -1 : a > b ? 1 : 0

/** Project a readable component, or a stable sentinel when it is unreadable. */
const componentIdentity = <A>(
  component: Component<A>,
  project: (value: A) => unknown,
): unknown =>
  component._tag === "unreadable" ? "unreadable" : project(component.value)

const sortJournal = (
  entries: ReadonlyArray<EventJournal.Entry>,
): ReadonlyArray<EventJournal.Entry> =>
  [...entries].sort((a, b) => EventJournal.EntryIdOrder(a.id, b.id))

const statusOr = (
  current: ProjectionStatus,
  next: ProjectionStatus,
): ProjectionStatus => {
  if (current._tag !== next._tag) return next
  switch (current._tag) {
    case "idle":
    case "failed":
      return current
    case "blocked":
      return next._tag === "blocked" &&
        current.journalEntries === next.journalEntries &&
        current.journalScans === next.journalScans &&
        JSON.stringify(current.reason) === JSON.stringify(next.reason)
        ? current
        : next
    case "ready":
      return next._tag === "ready" &&
        current.journalEntries === next.journalEntries &&
        current.appliedEntries === next.appliedEntries &&
        current.journalScans === next.journalScans
        ? current
        : next
  }
}

/**
 * Opens lazily, materializes committed journal entries into IndexedDB, and
 * keeps exact applied ids, a bound identity, and a generation in the same
 * transaction as the rows.
 *
 * Every reconcile samples progress/meta/rows (P) first, reads the journal once
 * (J), and commits only if the projection transaction re-reads the same full
 * identity. That prevents pairing a stale P with a newer J. Journal scanning,
 * resolution, and the projection transaction run under
 * `journal.withLock(storeId)`, which serializes EventLog writers for the bound
 * store. That lock alone is not the discard fence; cross-tab reset policy uses
 * the fence-first reset protocol and the existing scheduled-discard consumer.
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
    const binding = bindingToken({
      database: options.database,
      journalDatabase: options.journalDatabase,
      storeId: options.storeId,
    })
    // Every projection transaction reads/writes the same table set: identity,
    // ledger, reset control, and the domain's own stores.
    const tables: readonly [TableName<Version>, ...TableName<Version>[]] = [
      ProjectionMetaTable.tableName as TableName<Version>,
      ProgressTable.tableName as TableName<Version>,
      ProjectionResetTable.tableName as TableName<Version>,
      ...domain.tables,
    ]

    let dirty = false
    let loopStarted = false
    let initialized = false
    let opened: Opened<Version> | undefined
    let appliedEntries = 0
    let journalScans = 0
    let lastJournalEntries = 0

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

    const setReady = (journalEntries: number, journalScansCount: number) =>
      setStatus({
        _tag: "ready",
        journalEntries,
        appliedEntries,
        journalScans: journalScansCount,
      })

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

    const readComponent = <A, E>(
      read: Effect.Effect<A, E>,
    ): Effect.Effect<Component<A>, ProjectionError> =>
      Effect.gen(function* () {
        const exit = yield* Effect.exit(read)
        if (Exit.isSuccess(exit)) {
          return { _tag: "ok" as const, value: exit.value }
        }
        const error = errorOf(exit)
        if (isDecodeError(error)) return { _tag: "unreadable" as const }
        return yield* new ProjectionError({ operation: "read", cause: error })
      })

    const readSnapshotRaw = (
      qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
    ): Effect.Effect<Snapshot, ProjectionError> =>
      Effect.gen(function* () {
        const meta = yield* readComponent(
          metaOf(qb)
            .select()
            .equals(options.storeId)
            .pipe(Effect.map((rows) => rows[0])),
        )
        const ledger = yield* readComponent(
          progressOf(qb).select("byNamespace").equals(options.storeId),
        )
        const integrity = yield* readComponent(domain.integrity(qb))
        const reset = yield* readComponent(
          resetOf(qb)
            .select()
            .equals(options.storeId)
            .pipe(Effect.map((rows) => rows[0])),
        )
        return { meta, ledger, integrity, reset }
      })

    const readSnapshot = (
      qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
    ): Effect.Effect<Snapshot, ProjectionError> =>
      qb
        .withTransaction({ tables, mode: "readonly" })(readSnapshotRaw(qb))
        .pipe(
          Effect.mapError((cause) =>
            cause instanceof ProjectionError
              ? cause
              : new ProjectionError({ operation: "read", cause }),
          ),
        )

    const identityOf = (snapshot: Snapshot): string =>
      JSON.stringify([
        componentIdentity(snapshot.meta, (meta) =>
          meta === undefined
            ? null
            : [
                meta.binding,
                meta.generation,
                meta.schemaVersion,
                meta.rowCount,
                meta.rowDigest,
              ],
        ),
        componentIdentity(snapshot.ledger, (rows) =>
          rows
            .map((row) => [row.entryId, row.event, row.primaryKey])
            .sort((a, b) => entryIdStringOrder(a[0]!, b[0]!)),
        ),
        componentIdentity(snapshot.integrity, (integrity) => [
          integrity.rowCount,
          integrity.rowDigest,
        ]),
        // The pending tuple is part of the committed identity, so a stale
        // materializer's P0 cannot commit across a fence or phase advance.
        componentIdentity(snapshot.reset, (reset) =>
          reset === undefined
            ? null
            : [reset.binding, reset.token, reset.phase],
        ),
      ])

    const planFor = (
      snapshot: Snapshot,
      entries: ReadonlyArray<EventJournal.Entry>,
    ): Plan => {
      const relevant = entries.filter(domain.isRelevant)
      const journalIds = new Set(entries.map((entry) => entry.idString))
      const { meta, ledger, integrity } = snapshot
      // The ledger is the authority witness. If it is unreadable, authority
      // cannot be established, so fail closed instead of clearing anything.
      if (ledger._tag === "unreadable") {
        return { _tag: "blocked", reason: { _tag: "authorityUnknown" } }
      }
      // Every ledger id missing from the readable journal is unsupported
      // physical history loss. The local journal is append-only and compaction
      // only affects incoming/server backlog and cold views, so a newer
      // same-row event never justifies dropping a retained entry. Check this
      // before any corrupt/missing derived-state rebuild.
      const lost = ledger.value.filter((row) => !journalIds.has(row.entryId))
      if (lost.length > 0) {
        return {
          _tag: "blocked",
          reason: {
            _tag: "authorityLoss",
            missing: lost.map((row) => row.entryId),
          },
        }
      }
      // A malformed meta row may hide a different binding. Do not rebuild over
      // it; the binding guard must not be bypassed by unreadable metadata.
      if (meta._tag === "unreadable") {
        return { _tag: "blocked", reason: { _tag: "identityUnreadable" } }
      }
      const metaValue = meta.value
      if (metaValue !== undefined) {
        if (metaValue.binding !== binding) {
          return { _tag: "blocked", reason: { _tag: "bindingMismatch" } }
        }
        if (metaValue.schemaVersion !== domain.schemaVersion) {
          return { _tag: "rebuild", relevant }
        }
      }
      // The ledger proves which entries remain authoritative. If only the
      // rows are corrupt, replaying the retained journal is an explicit,
      // authority-validated derived rebuild.
      if (integrity._tag === "unreadable") {
        return { _tag: "rebuild", relevant }
      }
      if (metaValue === undefined) {
        if (ledger.value.length === 0 && integrity.value.rowCount === 0) {
          return relevant.length === 0
            ? { _tag: "noop", initializeMeta: true }
            : { _tag: "apply", pending: relevant }
        }
        return { _tag: "rebuild", relevant }
      }
      if (
        metaValue.rowCount !== integrity.value.rowCount ||
        metaValue.rowDigest !== integrity.value.rowDigest
      ) {
        return { _tag: "rebuild", relevant }
      }
      const applied = new Set(ledger.value.map((row) => row.entryId))
      const pending = relevant.filter((entry) => !applied.has(entry.idString))
      return pending.length === 0
        ? { _tag: "noop", initializeMeta: false }
        : { _tag: "apply", pending }
    }

    const prepareEntries = (
      entries: ReadonlyArray<EventJournal.Entry>,
      journal: ReadonlyArray<EventJournal.Entry>,
    ): Effect.Effect<ReadonlyArray<Prepared>, ProjectionError> =>
      Effect.forEach(entries, (entry) =>
        domain
          .prepare({
            storeId: options.storeId,
            entry,
            conflicts: conflictsFor(journal, entry),
          })
          .pipe(
            Effect.mapError(
              (error) =>
                new ProjectionError({
                  operation: error.operation,
                  cause: {
                    entryId: entry.idString,
                    event: entry.event,
                    cause: error.cause,
                  },
                }),
            ),
          ),
      )

    /**
     * Open one readwrite transaction over the shared table set, re-read the
     * full identity, and abort with `CasConflict` if it no longer matches P.
     * Both the materialization commit and the meta-only initialization share
     * this CAS guard and error normalization.
     */
    const writeTransaction = (
      value: Opened<Version>,
      snapshot: Snapshot,
      body: Effect.Effect<
        void,
        | ProjectionError
        | IndexedDbQueryBuilder.IndexedDbQueryError
        | CasConflict
      >,
    ): Effect.Effect<void, ProjectionError | CasConflict> =>
      value.qb
        .withTransaction({ tables, mode: "readwrite" })(
          Effect.gen(function* () {
            const current = yield* readSnapshotRaw(value.qb)
            if (identityOf(current) !== identityOf(snapshot)) {
              return yield* new CasConflict()
            }
            yield* body
          }),
        )
        .pipe(Effect.mapError(transactionError))

    const commit = (
      value: Opened<Version>,
      snapshot: Snapshot,
      plan: {
        readonly _tag: "apply" | "rebuild"
        readonly targets: ReadonlyArray<EventJournal.Entry>
      },
      prepared: ReadonlyArray<Prepared>,
      cleanup: Effect.Effect<
        void,
        IndexedDbQueryBuilder.IndexedDbQueryError
      > = Effect.void,
    ): Effect.Effect<void, ProjectionError | CasConflict> =>
      writeTransaction(
        value,
        snapshot,
        Effect.gen(function* () {
          if (plan._tag === "rebuild") {
            // Clear derived rows and this resource's ledger in the same
            // transaction that replays the retained journal.
            for (const table of domain.tables) {
              yield* value.qb.from(table).clear
            }
            yield* progressOf(value.qb)
              .delete("byNamespace")
              .equals(options.storeId)
          }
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
          const appliedAt = yield* Clock.currentTimeMillis
          yield* progressOf(value.qb).upsertAll(
            plan.targets.map((entry) => ({
              namespace: options.storeId,
              entryId: entry.idString,
              event: entry.event,
              primaryKey: entry.primaryKey,
              appliedAt,
            })),
          )
          const integrity = yield* domain.integrity(value.qb)
          const previousGeneration =
            snapshot.meta._tag === "ok"
              ? snapshot.meta.value?.generation
              : undefined
          const meta: MetaRow = {
            namespace: options.storeId,
            binding,
            // A rebuild never reuses a generation; a normal apply keeps it.
            generation:
              plan._tag === "rebuild" || previousGeneration === undefined
                ? randomToken()
                : previousGeneration,
            schemaVersion: domain.schemaVersion,
            rowCount: integrity.rowCount,
            rowDigest: integrity.rowDigest,
            updatedAt: appliedAt,
          }
          yield* metaOf(value.qb).upsert(meta)
          yield* cleanup
        }),
      )

    const initializeMeta = (
      value: Opened<Version>,
      snapshot: Snapshot,
    ): Effect.Effect<void, ProjectionError | CasConflict> =>
      writeTransaction(
        value,
        snapshot,
        Effect.gen(function* () {
          const integrity = yield* domain.integrity(value.qb)
          const updatedAt = yield* Clock.currentTimeMillis
          yield* metaOf(value.qb).upsert({
            namespace: options.storeId,
            binding,
            generation: randomToken(),
            schemaVersion: domain.schemaVersion,
            rowCount: integrity.rowCount,
            rowDigest: integrity.rowDigest,
            updatedAt,
          })
        }),
      )

    interface Outcome {
      readonly journalEntries: number
      readonly committed: ReadonlyArray<EventJournal.Entry>
      readonly cleared: boolean
      readonly blocked: boolean
    }

    const resetGate = options.resetGate
    // Explicit three-state marker evidence. `unavailable` must never be read as
    // "absent": marker absence is the completion proof, so a projection without
    // the discard transport blocks on any durable reset instead of completing.
    type MarkerState = "present" | "absent" | "unavailable"
    const markerState: Effect.Effect<MarkerState, ProjectionError> =
      resetGate === undefined
        ? Effect.succeed("unavailable")
        : resetGate.scheduled.pipe(
            Effect.map((present): MarkerState =>
              present ? "present" : "absent",
            ),
          )
    const requestMarker: Effect.Effect<void, ProjectionError> =
      resetGate === undefined
        ? Effect.fail(
            new ProjectionError({ operation: "reset", cause: "gate" }),
          )
        : resetGate.request

    const setBlocked = (
      reason: ProjectionBlockedReason,
      journalEntries: number,
    ): Effect.Effect<void> =>
      setStatus({ _tag: "blocked", reason, journalEntries, journalScans })

    /** Blocked status for the durable phase or a marker with no phase row. */
    const markBlockedReset = (
      phase: ProjectionResetPhase | "unfenced",
    ): Effect.Effect<void> =>
      setBlocked({ _tag: "resetPending", phase }, lastJournalEntries)

    const requestMarkerOnFailure = (phase: ProjectionResetPhase) =>
      requestMarker.pipe(Effect.tapError(() => markBlockedReset(phase)))

    /**
     * Preflight for a reset: a corrupt reset row or meta row hides the phase or
     * binding and is preserved, never silently overridden. An unreadable ledger
     * is clearable by this authorized fence; a corrupt meta is not.
     */
    const preflightReset = (
      snapshot: Snapshot,
    ): Effect.Effect<void, ProjectionBlocked> =>
      Effect.gen(function* () {
        if (snapshot.reset._tag === "unreadable")
          return yield* new ProjectionBlocked({
            reason: { _tag: "resetUnreadable" },
          })
        if (snapshot.meta._tag === "unreadable")
          return yield* new ProjectionBlocked({
            reason: { _tag: "identityUnreadable" },
          })
        const reset = snapshot.reset.value
        const meta = snapshot.meta.value
        if (
          (meta !== undefined && meta.binding !== binding) ||
          (reset !== undefined && reset.binding !== binding)
        )
          return yield* new ProjectionBlocked({
            reason: { _tag: "bindingMismatch" },
          })
      })

    /**
     * Fence-first: clear this resource's rows and ledger and write the durable
     * `needs-request` phase in one projection transaction. The journal is not
     * touched here, and no marker exists yet, so no crash window can delete the
     * journal before the fence is durable.
     */
    const fenceReset = (
      value: Opened<Version>,
      snapshot: Snapshot,
    ): Effect.Effect<void, ProjectionError | CasConflict> => {
      const token = randomToken()
      return Effect.gen(function* () {
        const requestedAt = yield* Clock.currentTimeMillis
        yield* writeTransaction(
          value,
          snapshot,
          Effect.gen(function* () {
            for (const table of domain.tables) {
              yield* value.qb.from(table).clear
            }
            yield* progressOf(value.qb)
              .delete("byNamespace")
              .equals(options.storeId)
            yield* resetOf(value.qb).upsert({
              phase: "needs-request",
              namespace: options.storeId,
              binding,
              token,
              requestedAt,
              phaseAt: requestedAt,
            })
          }),
        )
      })
    }

    /**
     * CAS-advance `needs-request` to `requested` after the marker request
     * succeeded. A stale tuple aborts and retries instead of advancing a
     * different reset.
     */
    const advanceReset = (
      value: Opened<Version>,
    ): Effect.Effect<void, ProjectionError | CasConflict> =>
      Effect.gen(function* () {
        const snapshot = yield* readSnapshot(value.qb)
        const reset =
          snapshot.reset._tag === "ok" ? snapshot.reset.value : undefined
        if (reset === undefined || reset.phase !== "needs-request") return
        const requestedPhaseAt = yield* Clock.currentTimeMillis
        yield* writeTransaction(
          value,
          snapshot,
          Effect.gen(function* () {
            const rows = yield* resetOf(value.qb)
              .select()
              .equals(options.storeId)
            const current = rows[0]
            if (
              current === undefined ||
              current.phase !== "needs-request" ||
              current.token !== reset.token ||
              current.binding !== binding
            )
              return yield* new CasConflict()
            yield* resetOf(value.qb).upsert({
              phase: "requested",
              namespace: options.storeId,
              binding,
              token: reset.token,
              requestedAt: reset.requestedAt,
              phaseAt: requestedPhaseAt,
            })
          }),
        )
      })

    /** Recovery always republishes and advances; marker absence proves nothing. */
    const recoverNeedsRequest = (
      value: Opened<Version>,
    ): Effect.Effect<void, ProjectionError | CasConflict> =>
      requestMarkerOnFailure("needs-request").pipe(
        Effect.andThen(advanceReset(value)),
      )

    /**
     * Completion proof: `requested` with the marker absent. A rebuild from the
     * current journal that also deletes the phase row, all in one transaction,
     * with a fresh non-reused generation.
     */
    const completeReset = (
      value: Opened<Version>,
      snapshot: Snapshot,
      targets: ReadonlyArray<EventJournal.Entry>,
      prepared: ReadonlyArray<Prepared>,
    ): Effect.Effect<void, ProjectionError | CasConflict> =>
      commit(
        value,
        snapshot,
        { _tag: "rebuild", targets },
        prepared,
        resetOf(value.qb).delete().equals(options.storeId),
      )

    const resetOnce = (
      value: Opened<Version>,
    ): Effect.Effect<
      ProjectionResetOutcome,
      ProjectionError | ProjectionBlocked | CasConflict
    > =>
      Effect.gen(function* () {
        const snapshot = yield* readSnapshot(value.qb)
        yield* preflightReset(snapshot)
        const reset =
          snapshot.reset._tag === "ok" ? snapshot.reset.value : undefined
        if (reset !== undefined && reset.phase === "requested") {
          // Repeated reset reuses the phase/token; never re-request while the
          // discard is already scheduled.
          yield* markBlockedReset("requested")
          return { _tag: "pending", phase: "requested" }
        }
        if (reset === undefined) {
          yield* fenceReset(value, snapshot)
        }
        // `needs-request` recovery always republishes and advances. Marker
        // absence never proves completion for this phase.
        yield* recoverNeedsRequest(value)
        yield* markBlockedReset("requested")
        return { _tag: "pending", phase: "requested" }
      })

    const attemptReset = (
      value: Opened<Version>,
    ): Effect.Effect<
      ProjectionResetOutcome,
      ProjectionError | ProjectionBlocked
    > =>
      Effect.gen(function* () {
        const maxAttempts = 4
        for (let attempt = 0; attempt < maxAttempts; attempt++) {
          const result = yield* Effect.exit(resetOnce(value))
          if (Exit.isSuccess(result)) return result.value
          const error = errorOf(result)
          if (error instanceof CasConflict) continue
          if (
            error instanceof ProjectionError ||
            error instanceof ProjectionBlocked
          )
            return yield* error
          return yield* Effect.failCause(
            result.cause as Cause.Cause<ProjectionError>,
          )
        }
        return yield* new ProjectionError({
          operation: "cas",
          cause: new Error("projection reset identity changed during commit"),
        })
      })

    const attemptOnce = (
      value: Opened<Version>,
    ): Effect.Effect<Outcome, ProjectionError | CasConflict> =>
      Effect.gen(function* () {
        const snapshot = yield* readSnapshot(value.qb)
        const entries = yield* value.journal.entries.pipe(
          Effect.mapBoth({
            onFailure: (cause) =>
              new ProjectionError({ operation: "journal", cause }),
            onSuccess: sortJournal,
          }),
        )
        journalScans += 1
        lastJournalEntries = entries.length

        const block = (reason: ProjectionBlockedReason) =>
          setBlocked(reason, entries.length).pipe(
            Effect.as({
              journalEntries: entries.length,
              committed: [],
              cleared: false,
              blocked: true,
            }),
          )

        // Reset control is checked before the authority/materialization plan.
        // A corrupt control row fails closed and is preserved.
        if (snapshot.reset._tag === "unreadable")
          return yield* block({ _tag: "resetUnreadable" })
        const reset = snapshot.reset.value
        if (reset !== undefined) {
          if (reset.binding !== binding)
            return yield* block({ _tag: "bindingMismatch" })
          const marker = yield* markerState
          // Without the discard transport there is no marker evidence at all.
          // Never infer absence: block and preserve the durable phase.
          if (marker === "unavailable")
            return yield* block({
              _tag: "resetPending",
              phase: reset.phase,
            })
          if (reset.phase === "needs-request") {
            // Crash/request-failure recovery: republish and advance under the
            // same journal lock. A late recovery cannot publish after a
            // completion because it loses the lock race and then sees no
            // `needs-request` row.
            yield* recoverNeedsRequest(value)
            return yield* block({ _tag: "resetPending", phase: "requested" })
          }
          // `requested`: only marker absence proves the consumer finished the
          // journal delete and remote-checkpoint cleanup.
          if (marker === "present")
            return yield* block({ _tag: "resetPending", phase: "requested" })
          const relevant = entries.filter(domain.isRelevant)
          const prepared = yield* prepareEntries(relevant, entries)
          yield* completeReset(value, snapshot, relevant, prepared)
          appliedEntries += relevant.length
          return {
            journalEntries: entries.length,
            committed: relevant,
            cleared: true,
            blocked: false,
          }
        }
        // A marker with no durable phase row is the legacy raw schedule path.
        // Reads and local writes fail closed, but the projection cannot claim
        // it fenced the journal before the marker existed. No gate means no
        // marker evidence, so there is nothing to block on here.
        if ((yield* markerState) === "present")
          return yield* block({ _tag: "resetPending", phase: "unfenced" })

        const plan = planFor(snapshot, entries)
        if (plan._tag === "blocked") {
          return yield* block(plan.reason)
        }
        if (plan._tag === "noop") {
          if (plan.initializeMeta) yield* initializeMeta(value, snapshot)
          return {
            journalEntries: entries.length,
            committed: [],
            cleared: false,
            blocked: false,
          }
        }
        const targets = plan._tag === "apply" ? plan.pending : plan.relevant
        const prepared = yield* prepareEntries(targets, entries)
        yield* commit(value, snapshot, { _tag: plan._tag, targets }, prepared)
        appliedEntries += targets.length
        return {
          journalEntries: entries.length,
          committed: targets,
          cleared: plan._tag === "rebuild",
          blocked: false,
        }
      })

    const attemptReconcile = (
      value: Opened<Version>,
    ): Effect.Effect<void, ProjectionError> =>
      Effect.gen(function* () {
        const maxAttempts = 4
        for (let attempt = 0; attempt < maxAttempts; attempt++) {
          const result = yield* Effect.exit(attemptOnce(value))
          if (Exit.isSuccess(result)) {
            const outcome = result.value
            if (outcome.blocked) return
            if (outcome.committed.length > 0 || outcome.cleared) {
              // Post-commit only: never invalidate inside the transaction.
              yield* value.reactivity
                .invalidate(domain.reactivityKeys(outcome.committed))
                .pipe(
                  Effect.mapError(
                    (cause) =>
                      new ProjectionError({
                        operation: "invalidate",
                        cause,
                      }),
                  ),
                )
              yield* SubscriptionRef.update(revision, (value) => value + 1)
            }
            yield* setReady(outcome.journalEntries, journalScans)
            return
          }
          const error = errorOf(result)
          if (error instanceof CasConflict) continue
          if (error instanceof ProjectionError) {
            return yield* error
          }
          return yield* Effect.failCause(
            result.cause as Cause.Cause<ProjectionError>,
          )
        }
        return yield* new ProjectionError({
          operation: "cas",
          cause: new Error("projection identity changed during commit"),
        })
      })

    const lockedReconcile = (value: Opened<Version>) =>
      // Journal lock first, projection transactions after. Never acquire the
      // journal lock inside a projection transaction.
      value.journal.withLock(options.storeId)(attemptReconcile(value))

    const sync = (always: boolean): Effect.Effect<void> =>
      settle(
        lock.withPermit(
          Effect.gen(function* () {
            yield* ensureLoop
            const value = yield* ensureOpen
            if (always || !initialized) {
              yield* lockedReconcile(value)
              initialized = true
            }
          }),
        ),
      )

    const started = sync(false)
    const reconcile = sync(true)

    const dieBlocked = (
      reason: ProjectionBlockedReason,
    ): Effect.Effect<never> => Effect.die(new ProjectionBlocked({ reason }))

    /**
     * Read gate: the marker is checked outside IndexedDB (fail closed), then a
     * single read-only transaction validates the reset row and the meta binding
     * together with the rows. A stale ready status is not authority.
     */
    const readValidated = (
      value: Opened<Version>,
    ): Effect.Effect<ReadonlyArray<Row>, ProjectionError> =>
      Effect.gen(function* () {
        // The marker check is additional evidence; `unavailable` is not proof
        // of absence. The reset row below is the authoritative pending check.
        if ((yield* markerState) === "present")
          return yield* dieBlocked({
            _tag: "resetPending",
            phase: "unfenced",
          })
        const found = yield* value.qb
          .withTransaction({ tables, mode: "readonly" })(
            Effect.gen(function* () {
              const reset = yield* readComponent(
                resetOf(value.qb)
                  .select()
                  .equals(options.storeId)
                  .pipe(Effect.map((rows) => rows[0])),
              )
              const meta = yield* readComponent(
                metaOf(value.qb)
                  .select()
                  .equals(options.storeId)
                  .pipe(Effect.map((rows) => rows[0])),
              )
              const rows = yield* domain.read(value.qb)
              return { reset, meta, rows }
            }),
          )
          .pipe(
            Effect.mapError((cause) =>
              cause instanceof ProjectionError
                ? cause
                : new ProjectionError({ operation: "read", cause }),
            ),
          )
        if (found.reset._tag === "unreadable")
          return yield* dieBlocked({ _tag: "resetUnreadable" })
        if (found.reset.value !== undefined)
          return yield* dieBlocked({
            _tag: "resetPending",
            phase: found.reset.value.phase,
          })
        if (found.meta._tag === "unreadable")
          return yield* dieBlocked({ _tag: "identityUnreadable" })
        const meta = found.meta.value
        // `started` initializes meta; a missing or foreign binding here is a
        // fail-closed identity mismatch, not a current empty projection.
        if (meta === undefined || meta.binding !== binding)
          return yield* dieBlocked({ _tag: "bindingMismatch" })
        return found.rows
      })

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
            Effect.flatMap((current) => {
              switch (current._tag) {
                case "failed":
                  return Effect.die(
                    new ProjectionUnavailable({ error: current.error }),
                  )
                case "blocked":
                  return dieBlocked(current.reason)
                default:
                  return readValidated(value).pipe(
                    Effect.catchTag("ProjectionError", (error) =>
                      Effect.die(new ProjectionUnavailable({ error })),
                    ),
                  )
              }
            }),
          )
        }),
      ),
    )

    const reset: ProjectionService<Row>["reset"] = lock.withPermit(
      Effect.gen(function* () {
        if (resetGate === undefined)
          return yield* new ProjectionResetUnavailable({ reason: "gate" })
        const value = yield* ensureOpen
        // The fence, marker request, advance, recovery, and completion all run
        // inside one journal resource lock. The marker write stays outside any
        // projection transaction.
        return yield* value.journal.withLock(options.storeId)(
          attemptReset(value),
        )
      }),
    )

    return {
      read,
      changes: SubscriptionRef.changes(revision).pipe(
        Stream.map(() => undefined),
      ),
      statusChanges: SubscriptionRef.changes(status),
      healthChanges: SubscriptionRef.changes(health).pipe(
        // Skip the replayed current tag; existing subscribers are woken only by
        // a real idle/ready/failed/blocked transition, including recovery.
        Stream.drop(1),
        Stream.map(() => undefined),
      ),
      status: SubscriptionRef.get(status),
      reconcile,
      started,
      reset,
    }
  })

/**
 * Dedicated read-only connection for the pre-commit local write gate. It never
 * touches the projection's open/reconcile semaphore and never nests a journal
 * lock, so a local write holding the journal lock cannot deadlock a reconcile
 * that holds the projection semaphore and is waiting for the journal lock.
 *
 * It opens lazily in the caller's scope and closes with it. Today the journal
 * lock serializes local writes, so the lazy open is not observed racing itself;
 * concurrency-safe deduplication of that open is not proven and is P03c work.
 */
export const makeProjectionWriteGate = <
  Version extends IndexedDbVersion.AnyWithProps,
>(options: {
  readonly schema: ProjectionSchema<Version>
  readonly database: string
  readonly storeId: EventLogMessage.StoreId
  readonly indexedDb: Layer.Layer<IndexedDb.IndexedDb>
  readonly scheduled: Effect.Effect<boolean, ProjectionError>
}): Effect.Effect<ProjectionWriteGate["Service"], never, Scope.Scope> =>
  Effect.gen(function* () {
    const scope = yield* Scope.Scope
    const tables: readonly [TableName<Version>] = [
      ProjectionResetTable.tableName as TableName<Version>,
    ]
    let opened:
      | { readonly qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version> }
      | undefined

    const open: Effect.Effect<{
      readonly qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>
    }> = Effect.gen(function* () {
      const attempt = yield* Scope.make()
      const result = yield* Effect.exit(
        Effect.gen(function* () {
          const databaseContext = yield* Layer.buildWithScope(
            options.schema
              .layer(options.database)
              .pipe(Layer.provide(options.indexedDb)),
            attempt,
          )
          const database = Context.get(
            databaseContext,
            IndexedDbDatabase.IndexedDbDatabase,
          )
          const qb = yield* options.schema.getQueryBuilder.pipe(
            Effect.provideService(
              IndexedDbDatabase.IndexedDbDatabase,
              database,
            ),
          )
          return { qb }
        }),
      )
      if (Exit.isFailure(result)) {
        yield* Scope.close(attempt, result)
        return yield* Effect.die(
          new ProjectionError({ operation: "open", cause: errorOf(result) }),
        )
      }
      yield* Scope.addFinalizer(scope, Scope.close(attempt, Exit.void))
      return result.value
    })

    const ensureOpen = Effect.suspend(() => {
      if (opened !== undefined) return Effect.succeed(opened)
      return open.pipe(
        Effect.tap((value) =>
          Effect.sync(() => {
            opened = value
          }),
        ),
      )
    })

    const check: Effect.Effect<void> = Effect.gen(function* () {
      if (yield* options.scheduled.pipe(Effect.orDie))
        return yield* Effect.die(
          new ProjectionResetPending({ phase: "unfenced" }),
        )
      const value = yield* ensureOpen
      const result = yield* Effect.exit(
        value.qb.withTransaction({ tables, mode: "readonly" })(
          resetOf(value.qb).select().equals(options.storeId),
        ),
      )
      if (Exit.isFailure(result))
        // An unreadable control row must block writes, never allow them.
        return yield* Effect.die(
          new ProjectionResetPending({ phase: "unreadable" }),
        )
      const reset = result.value[0]
      if (reset !== undefined)
        return yield* Effect.die(
          new ProjectionResetPending({ phase: reset.phase }),
        )
    })

    return ProjectionWriteGate.of({ check })
  })
