import * as Context from "effect/Context"
import * as Data from "effect/Data"
import type * as Effect from "effect/Effect"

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
