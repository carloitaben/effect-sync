import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Scope from "effect/Scope"
import type { AccountProjection } from "../replication/AccountProjection.ts"
import type { AccountProjectionVersion } from "../replication/AccountProjectionSchema.ts"
import {
  type ProjectionRuntimeFailure,
  type ProjectionRuntimeShape,
  makeProjectionRuntime,
} from "../replication/ProjectionRuntime.ts"
import type { ReplicaPlatform } from "../replication/ReplicaPlatform.ts"
import { makePreferenceProjection } from "./PreferenceMaterializer.ts"
import type { PreferenceProjectionRow } from "./PreferenceProjection.ts"
import { PreferencesDescriptor } from "./PreferencesDescriptor.ts"

/**
 * The persistent preference vertical for one account runtime. It reuses the
 * account's single projection owner, physical database, progress, and revision
 * control rows; there is no preference-specific database or worker.
 */
export type PreferenceProjectionRuntimeShape =
  ProjectionRuntimeShape<PreferenceProjectionRow>

export class PreferenceProjectionRuntime extends Context.Service<
  PreferenceProjectionRuntime,
  PreferenceProjectionRuntimeShape
>()("Preferences/ProjectionRuntime") {}

export const make = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof AccountProjectionVersion>
  readonly platform: ReplicaPlatform
}): Effect.Effect<
  PreferenceProjectionRuntimeShape,
  ProjectionRuntimeFailure,
  Scope.Scope
> =>
  makeProjectionRuntime({
    label: "preference",
    owner: options.owner,
    platform: options.platform,
    journalDatabase: PreferencesDescriptor.resource.journalDatabase(
      options.account,
    ),
    makeMaterializer: (journal) =>
      makePreferenceProjection({
        account: options.account,
        owner: options.owner,
        journal,
      }),
  })
