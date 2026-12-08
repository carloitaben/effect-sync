import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import { replayAll } from "../replication/JournalReplay.ts"
import { PreferenceProjection } from "./PreferenceProjection.ts"
import {
  PreferencesDefinition,
  UserPreferenceCompaction,
} from "./Preferences.ts"
import { PreferencesDescriptor } from "./PreferencesDescriptor.ts"
import * as PreferencesHandlers from "./PreferencesHandlers.ts"

/**
 * Explicit in-memory adapter. It runs the native EventRow handlers against the
 * explicit-assignment map and needs no IndexedDB; tests and the cold oracle use
 * it, and it is never selected as an automatic fallback.
 */
export const layerMemory = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.layer(
    BrowserReplica.accountResource(layerOwner, {
      name: "preferences",
      resource: PreferencesDescriptor.resource,
      compaction: UserPreferenceCompaction,
    }),
    {
      name: "preferences",
      definition: PreferencesDefinition,
      handlers: PreferencesHandlers.layerMemory.pipe(
        Layer.provideMerge(PreferencesHandlers.projectionLayer),
      ),
      changes: Effect.map(PreferencesHandlers.Projection, (projection) =>
        projection.changes.pipe(Stream.map(() => undefined)),
      ),
      replay: replayAll,
    },
  )

/**
 * Persistent preference vertical. Explicit assignments are derived from the
 * durable journal into the shared account projection; the default record is
 * merged on read. The account owner and checked projection database are
 * supplied once by the account composition root and shared with every other
 * vertical.
 */
export const layer = BrowserReplica.persistent(PreferencesDefinition, {
  name: "preferences",
  descriptor: PreferencesDescriptor,
  projection: PreferenceProjection,
  handlers: PreferencesHandlers.layer,
  compaction: UserPreferenceCompaction,
})
