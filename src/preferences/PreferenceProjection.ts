import { IndexedDbTable } from "@effect/platform-browser"
import * as Schema from "effect/Schema"
import * as Projection from "../replication/projection/Projection.ts"
import {
  UserPreferenceAssignment,
  UserPreferenceSetting,
  userPreferenceDefaults,
  type PreferenceValues,
} from "./Preferences.ts"

/**
 * Explicit per-setting assignments for the account projection database.
 *
 * Only assignments the journal actually set are stored: the three defaults are
 * never materialized as rows. The existing `UserPreferenceAssignment.v1`
 * EventRow schema stays unchanged; this table adds only the bound account
 * namespace and the `byNamespace` index so reads, applies, and rebuilds stay
 * inside one resource's rows in a shared physical table.
 */
export const PreferenceProjectionTable = IndexedDbTable.make({
  name: "preference-resource",
  schema: Schema.Struct({
    namespace: Schema.String,
    setting: UserPreferenceSetting,
    value: Schema.Boolean,
  }),
  keyPath: ["namespace", "setting"],
  indexes: { byNamespace: "namespace" },
})

export type PreferenceProjectionRow = Schema.Schema.Type<
  typeof PreferenceProjectionTable.tableSchema
>

/**
 * The native version this resource materializes into: its own table plus the
 * shared projection control tables. The application composes the physical
 * database from these tables; the domain never imports that composition.
 */
export const PreferenceProjectionVersion = Projection.version(
  PreferenceProjectionTable,
)

/**
 * The settled preference projection: explicit `UserPreferenceAssignment.v1`
 * rows with native set/patch/remove semantics and the apply-first consumption
 * surface. Defaults are never rows; handlers merge them on read.
 */
export const PreferenceProjection = Projection.eventRow(
  UserPreferenceAssignment,
  {
    version: PreferenceProjectionVersion,
    table: PreferenceProjectionTable,
    schemaVersion: 1,
  },
)

/**
 * Merge the persisted explicit assignments over the *current* defaults on every
 * read. Defaults are never captured into a row or a layer-time snapshot, so a
 * later default change is not frozen out by an old projection and an explicit
 * assignment equal to today's default still persists (and keeps its own row).
 */
export const preferenceValuesOf = (
  rows: ReadonlyArray<{
    readonly setting: UserPreferenceSetting
    readonly value: boolean
  }>,
): PreferenceValues => {
  const values = { ...userPreferenceDefaults }
  for (const row of rows) values[row.setting] = row.value
  return values
}
