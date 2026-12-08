import * as Effect from "effect/Effect"
import type { EventJournal } from "effect/eventlog"
import type { AccountProjection } from "../replication/browser/AccountProjection.ts"
import * as Projection from "../replication/projection/Projection.ts"
import {
  makeProjectionMaterializer,
  type ProjectionBindingError,
  type ProjectionMaterializer,
} from "../replication/projection/ProjectionMaterializer.ts"
import { ProjectionControls } from "../replication/projection/ProjectionSchema.ts"
import {
  PreferenceProjectionTable,
  PreferenceProjectionVersion,
  type PreferenceProjectionRow,
} from "./PreferenceProjection.ts"
import { PreferenceStore, UserPreferenceAssignment } from "./Preferences.ts"

/**
 * Native EventRow projection for explicit preference assignments. The generic
 * factory owns the unchanged `UserPreferenceAssignment.v1` set/patch/remove
 * semantics, namespaced rows, and malformed-key no-op; defaults are still
 * merged only when a full preference record is read.
 */
export const PreferenceProjectionDomain = Projection.eventRow(
  UserPreferenceAssignment,
  {
    version: PreferenceProjectionVersion,
    table: PreferenceProjectionTable,
    schemaVersion: 1,
  },
)

/** The preference vertical on top of the account-scoped materialization seam. */
export const makePreferenceProjection = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof PreferenceProjectionVersion>
  readonly journal: EventJournal.EventJournal["Service"]
}): Effect.Effect<
  ProjectionMaterializer<PreferenceProjectionRow>,
  ProjectionBindingError
> =>
  makeProjectionMaterializer({
    owner: options.owner,
    journal: options.journal,
    storeId: PreferenceStore.make(options.account),
    binding: {
      parse: PreferenceStore.parse,
      resourceKey: options.account,
    },
    controls: ProjectionControls,
    domain: PreferenceProjectionDomain,
  })
