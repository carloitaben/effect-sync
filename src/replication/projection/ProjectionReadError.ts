import * as Data from "effect/Data"
import * as Schema from "effect/Schema"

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
  | "schema-newer"
  | "progress-unknown"
  | "materialization"

/**
 * The persisted projection no longer agrees with the durable journal or its
 * expected content schema. Older semantic versions rebuild automatically only
 * after all persisted progress has been validated against the journal;
 * corruption and unknown progress still require explicit local repair.
 */
export class ProjectionRepairRequired extends Data.TaggedError(
  "ProjectionRepairRequired",
)<{
  readonly reason: ProjectionRepairReason
}> {
  override readonly message =
    this.reason === "schema-newer"
      ? "projection was created by a newer version; compatible code is required"
      : this.reason === "schema-version"
        ? "projection schema version mismatch; older state requires apply/rebuild, newer state requires compatible code"
        : `projection ${this.reason} requires an explicit local rebuild; the durable journal remains authoritative`
}

/** A static resource binding was wired to the wrong native namespace. */
export class ProjectionBindingError extends Data.TaggedError(
  "ProjectionBindingError",
)<{
  readonly storeId: string
  readonly resourceKey: string
}> {
  override readonly message = `projection namespace ${this.storeId} is not bound to resource ${this.resourceKey}`
}

export type ReloadReason =
  | { readonly _tag: "VersionChange"; readonly newVersion: number | null }
  /** This tab's code is older than the durable database. */
  | { readonly _tag: "VersionTooNew" }
  /** Another connection blocked this open; the native request cannot be cancelled. */
  | { readonly _tag: "Blocked" }

/** Observable lifecycle of the one lazily opened account projection connection. */
export type Session =
  | { readonly _tag: "Uninitialized" }
  | { readonly _tag: "Opening" }
  | { readonly _tag: "Open"; readonly databaseVersion: number }
  | { readonly _tag: "ReloadRequired"; readonly reason: ReloadReason }
  | { readonly _tag: "Failed"; readonly cause: unknown }
  | { readonly _tag: "Released" }

export type UnavailableSession = Exclude<
  Session,
  { readonly _tag: "Uninitialized" | "Opening" | "Open" }
>

export class SessionError extends Data.TaggedError("SessionError")<{
  readonly session: UnavailableSession
}> {
  override readonly message = `projection session unavailable: ${this.session._tag}`
}

/** The actual database does not declare a requested table exactly. */
export type ProjectionDatabaseMismatchReason = "missing-table" | "table-schema"

/**
 * The acquired database cannot serve the requested native version: a table is
 * absent, or it has the same name but a different schema instance. The request
 * is rejected before any typed query or transaction runs, so an incompatible
 * derived database never produces rows, progress, or writes.
 */
export class ProjectionDatabaseMismatch extends Data.TaggedError(
  "ProjectionDatabaseMismatch",
)<{
  readonly table: string
  readonly reason: ProjectionDatabaseMismatchReason
}> {
  override readonly message =
    this.reason === "missing-table"
      ? `projection database is missing table ${this.table}`
      : `projection database declares a different schema for table ${this.table}`
}

/**
 * Shared recognition schema for projection read failures. Each member uses
 * instance identity, so plain lookalike objects are not accepted.
 */
export const ProjectionReadError = Schema.Union([
  Schema.instanceOf(ProjectionError),
  Schema.instanceOf(ProjectionRepairRequired),
  Schema.instanceOf(ProjectionBindingError),
  Schema.instanceOf(ProjectionDatabaseMismatch),
  Schema.instanceOf(SessionError),
])

export type ProjectionReadError = typeof ProjectionReadError.Type
