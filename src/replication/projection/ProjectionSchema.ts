import { IndexedDbTable, IndexedDbVersion } from "@effect/platform-browser"
import * as Schema from "effect/Schema"

/**
 * Durable applied EventJournal entry IDs for one resource namespace. The full
 * set is retained because remote imports can arrive retroactively and out of
 * order; a maximum row id is never used as a missing-entry cursor.
 */
export const ProjectionProgressTable = IndexedDbTable.make({
  name: "projection-progress",
  schema: Schema.Struct({
    namespace: Schema.String,
    entryId: Schema.String,
  }),
  keyPath: ["namespace", "entryId"],
  indexes: { byNamespace: "namespace" },
})

export type ProjectionProgressRow = Schema.Schema.Type<
  typeof ProjectionProgressTable.tableSchema
>

/**
 * One control row per resource: derived content schema version and the durable
 * revision that alone fences apply/rebuild. There is no reset state, row
 * digest, generation registry, binding token, or diagnostic ledger.
 */
export const ProjectionMetaTable = IndexedDbTable.make({
  name: "projection-meta",
  schema: Schema.Struct({
    namespace: Schema.String,
    schemaVersion: Schema.Int,
    revision: Schema.Int,
  }),
  keyPath: "namespace",
})

export type ProjectionMetaRow = Schema.Schema.Type<
  typeof ProjectionMetaTable.tableSchema
>

/**
 * Every durable projection version declares the control tables next to its
 * resource tables. No application table name appears here.
 */
export const ProjectionControlTables = [
  ProjectionProgressTable,
  ProjectionMetaTable,
] as const

export type ProjectionControlTable = (typeof ProjectionControlTables)[number]

/** A native version containing only the shared control tables. */
export const ProjectionControlVersion = IndexedDbVersion.make(
  ...ProjectionControlTables,
)

export type ProjectionControlVersion = typeof ProjectionControlVersion

/**
 * A resource's own native version: its table plus the shared control tables.
 * Domains declare this instead of naming the application's whole database, and
 * a materializer derives the same type from the table alone.
 */
export type ProjectionVersion<Table extends IndexedDbTable.AnyWithProps> =
  IndexedDbVersion.IndexedDbVersion<ProjectionControlTable | Table>

/** The control-table names of one concrete native version. */
export interface ProjectionControlNames<
  Version extends IndexedDbVersion.AnyWithProps,
> {
  readonly meta: IndexedDbTable.TableName<IndexedDbVersion.Tables<Version>>
  readonly progress: IndexedDbTable.TableName<IndexedDbVersion.Tables<Version>>
}

/** The physical control tables, checked against the caller's native version. */
export const ProjectionControls = {
  meta: ProjectionMetaTable.tableName,
  progress: ProjectionProgressTable.tableName,
} as const

/** Declare a resource's native version from its own table. */
export const projectionVersion = <
  const Table extends IndexedDbTable.AnyWithProps,
>(
  table: Table,
): ProjectionVersion<Table> =>
  IndexedDbVersion.make(...ProjectionControlTables, table)
