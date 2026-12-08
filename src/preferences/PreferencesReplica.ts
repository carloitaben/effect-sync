import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import { replayAll } from "../replication/JournalReplay.ts"
import { PreferenceProjectionRuntime } from "./PreferenceRuntime.ts"
import * as PreferenceRuntime from "./PreferenceRuntime.ts"
import {
  PreferencesDefinition,
  UserPreferenceCompaction,
} from "./Preferences.ts"
import { PreferencesDescriptor } from "./PreferencesDescriptor.ts"
import * as PreferencesHandlers from "./PreferencesHandlers.ts"

const resource = {
  name: "preferences",
  resource: PreferencesDescriptor.resource,
  compaction: UserPreferenceCompaction,
}

/**
 * Explicit in-memory adapter. It runs the native EventRow handlers against the
 * explicit-assignment map and needs no IndexedDB; tests and the cold oracle use
 * it, and it is never selected as an automatic fallback.
 */
export const layerMemory = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.layer(BrowserReplica.accountResource(layerOwner, resource), {
    name: resource.name,
    definition: PreferencesDefinition,
    handlers: PreferencesHandlers.layer.pipe(
      Layer.provideMerge(PreferencesHandlers.projectionLayer),
    ),
    changes: Effect.map(PreferencesHandlers.Projection, (projection) =>
      projection.changes.pipe(Stream.map(() => undefined)),
    ),
    replay: replayAll,
  })

/**
 * Production preference vertical. Explicit assignments are derived from the
 * durable journal into the shared account projection; the default record is
 * merged on read. The account projection owner and physical database come from
 * the account runtime and are shared with bookmarks, characters, and the
 * directory cache.
 */
export const layer = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.persistent(
    BrowserReplica.accountResource(layerOwner, resource),
    {
      name: resource.name,
      definition: PreferencesDefinition,
      runtime: {
        service: PreferenceProjectionRuntime,
        make: PreferenceRuntime.make,
      },
      handlers: PreferencesHandlers.persistentLayer,
      locals: Layer.empty,
    },
  )
