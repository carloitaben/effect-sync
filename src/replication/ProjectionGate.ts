import * as Context from "effect/Context"
import * as Data from "effect/Data"
import type * as Effect from "effect/Effect"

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

/**
 * Opaque projection failure. It lives beside the control/gate contract so the
 * production replica route does not need the materialization engine to type the
 * scheduled-discard marker transport.
 */
export class ProjectionError extends Data.TaggedError("ProjectionError")<{
  readonly operation: ProjectionOperation
  readonly cause: unknown
}> {}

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

/** Durable reset phase shared by the control row, status, and pre-commit gate. */
export const PROJECTION_RESET_PHASES = ["needs-request", "requested"] as const

export type ProjectionResetPhase = (typeof PROJECTION_RESET_PHASES)[number]

/**
 * Tagged defect for the pre-commit local write gate. `Schema.Never` event error
 * schemas cannot carry a typed rejection, so a local mutation dies before the
 * journal insert and the caller sees this defect instead of a committed event.
 */
export class ProjectionResetPending extends Data.TaggedError(
  "ProjectionResetPending",
)<{
  readonly phase: ProjectionResetPhase | "unfenced" | "unreadable"
}> {
  override readonly message = `projection reset pending: ${this.phase}`
}

/**
 * Pre-commit local-write gate. `Replica.handle` checks it for `source: "local"`
 * inside the journal lock but before the journal insert, using its own
 * read-only connection: no projection semaphore and no nested journal lock.
 *
 * Kept in its own module so the production replica route depends on the small
 * gate contract, not the whole projection engine.
 */
export class ProjectionWriteGate extends Context.Service<
  ProjectionWriteGate,
  {
    /** Dies with `ProjectionResetPending` while a reset fence/phase exists. */
    readonly check: Effect.Effect<void>
  }
>()("Replication/Projection/WriteGate") {}
