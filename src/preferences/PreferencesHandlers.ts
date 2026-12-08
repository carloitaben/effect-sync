import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as RowProjection from "../replication/RowProjection.ts"
import { preferenceValuesOf } from "./PreferenceProjection.ts"
import { PreferenceProjectionRuntime } from "./PreferenceRuntime.ts"
import {
  ReadPreferences,
  UserPreferenceAssignment,
  WritePreference,
} from "./Preferences.ts"

type PreferenceAssignment = typeof UserPreferenceAssignment.schema.Type

const makeProjection = RowProjection.makeMapProjection(
  (assignment: PreferenceAssignment) => assignment.setting,
)

/**
 * Explicit in-memory adapter over the *explicit assignments* only. It reuses
 * the generic keyed row projection, whose `patch` is a no-op on a missing row
 * and whose `remove` deletes the row, matching the native EventRow contract.
 * Defaults are merged when the full record is read, never stored.
 */
export class Projection extends Context.Service<
  Projection,
  Effect.Success<typeof makeProjection>
>()("Preferences/Projection") {}

export const projectionLayer = Layer.effect(Projection, makeProjection)

const readPreferences = ReadPreferences.toLayer(
  Effect.map(
    Projection,
    (projection) => () =>
      Effect.map(SubscriptionRef.get(projection.ref), (rows) =>
        preferenceValuesOf([...rows.values()]),
      ),
  ),
)

const writePreference = WritePreference.toLayer(
  Effect.map(Projection, (projection) =>
    EventRow.handler(UserPreferenceAssignment, projection),
  ),
)

/** Explicit in-memory adapter: an optional adapter, not a storage fallback. */
export const layer = Layer.merge(writePreference, readPreferences)

/**
 * Persistent handlers. The native EventRow handler stays journal-only: it
 * validates the payload and resolves set/patch/remove but writes no rows. The
 * materializer only runs after the journal commit (afterWrite) or on a read,
 * never inside the journal transaction. `ReadPreferences` still returns the full
 * boolean record: explicit assignments merged over the current defaults.
 */
export const persistentLayer = Layer.merge(
  WritePreference.toLayer(
    RowProjection.journalOnlyHandler(UserPreferenceAssignment),
  ),
  ReadPreferences.toLayer(
    Effect.map(
      PreferenceProjectionRuntime,
      (runtime) => () =>
        runtime.all.pipe(
          // `ReadPreferences` has no error channel; a projection storage failure
          // is a defect carrying the explicit ProjectionError so the Atom is a
          // visible failure rather than stale/empty healthy defaults.
          Effect.orDie,
          Effect.map(preferenceValuesOf),
        ),
    ),
  ),
)

/** Coarse changes for the persistent vertical (committed apply, hints, session). */
export const persistentChanges = Effect.map(
  PreferenceProjectionRuntime,
  (runtime) => runtime.changes,
)
