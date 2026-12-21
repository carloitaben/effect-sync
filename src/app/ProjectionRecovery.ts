import * as Cause from "effect/Cause"
import * as Option from "effect/Option"
import {
  ProjectionBindingError,
  ProjectionDatabaseMismatch,
  ProjectionError,
  ProjectionRepairRequired,
  SessionError,
  type UnavailableSession,
} from "../replication/projection/ProjectionReadError.ts"

export type ReloadRecoveryReason =
  | "blocked"
  | "newer"
  | "released"
  | "failed"
  | "session"

export type UnexpectedFailureKind =
  | "defect"
  | "interruption"
  | "mixed"
  | "unknown"

export type ProjectionRecovery =
  | { readonly _tag: "Reload"; readonly reason: ReloadRecoveryReason }
  /** Known out-of-date derived rows; rebuild is the specific repair. */
  | { readonly _tag: "Rebuild" }
  /** A typed read fault; rows may be damaged but are not known stale. */
  | { readonly _tag: "Storage" }
  /** A defect, interruption, or unknown cause; never claim stale storage. */
  | {
      readonly _tag: "Unexpected"
      readonly kind: UnexpectedFailureKind
    }

const reload = (reason: ReloadRecoveryReason): ProjectionRecovery => ({
  _tag: "Reload",
  reason,
})

const classifySession = (session: UnavailableSession): ProjectionRecovery => {
  switch (session._tag) {
    case "ReloadRequired":
      return reload(session.reason._tag === "Blocked" ? "blocked" : "newer")
    case "Released":
      return reload("released")
    case "Failed":
      return reload("failed")
    default:
      return reload("session")
  }
}

const classifyTypedError = (error: unknown): ProjectionRecovery => {
  if (error instanceof SessionError) return classifySession(error.session)
  if (error instanceof ProjectionRepairRequired)
    return error.reason === "schema-newer"
      ? reload("newer")
      : { _tag: "Rebuild" }
  if (
    error instanceof ProjectionError ||
    error instanceof ProjectionBindingError ||
    error instanceof ProjectionDatabaseMismatch
  )
    return { _tag: "Storage" }
  return { _tag: "Unexpected", kind: "unknown" }
}

const classifyCause = (cause: Cause.Cause<unknown>): ProjectionRecovery => {
  const typed = Cause.findErrorOption(cause)
  const failures = cause.reasons.filter(Cause.isFailReason)
  const hasDie = cause.reasons.some(Cause.isDieReason)
  const hasInterrupt = cause.reasons.some(Cause.isInterruptReason)
  // A defect, interruption, or mixed cause is never hidden behind a typed
  // failure. No production query wraps ProjectionReadError in a defect now
  // that query contracts carry it in the typed error channel.
  if (hasDie || hasInterrupt) {
    const kind: UnexpectedFailureKind =
      hasDie && hasInterrupt
        ? "mixed"
        : hasDie
          ? failures.length > 0
            ? "mixed"
            : "defect"
          : failures.length > 0
            ? "mixed"
            : "interruption"
    return { _tag: "Unexpected", kind }
  }
  if (Option.isNone(typed)) return { _tag: "Unexpected", kind: "unknown" }
  if (failures.length !== 1) return { _tag: "Unexpected", kind: "mixed" }
  return classifyTypedError(typed.value)
}

/**
 * Classify a projection query/rebuild cause at the app boundary. A failed
 * rebuild that discovers a reload-only cause takes precedence over the
 * original read failure; every other rebuild failure keeps the original
 * classification and remains visible as its own raw error.
 */
export const classifyProjectionRecovery = (
  cause: Cause.Cause<unknown>,
  rebuildCause?: Cause.Cause<unknown>,
): ProjectionRecovery => {
  if (rebuildCause !== undefined) {
    const afterRebuild = classifyCause(rebuildCause)
    if (afterRebuild._tag === "Reload") return afterRebuild
  }
  return classifyCause(cause)
}
