import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  PreferencesDefinition,
  UserPreferenceCompaction,
} from "../preferences/Preferences.ts"
import { PreferencesDescriptor } from "../preferences/PreferencesDescriptor.ts"
import * as PreferencesHandlers from "../preferences/PreferencesHandlers.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"

const resource = {
  name: "preferences",
  resource: PreferencesDescriptor.resource,
  compaction: UserPreferenceCompaction,
}

export const layer = <E, R>(
  layerOwner: Layer.Layer<BrowserReplica.Owner, E, R>,
) =>
  BrowserReplica.layer(BrowserReplica.accountResource(layerOwner, resource), {
    name: resource.name,
    definition: PreferencesDefinition,
    handlers: PreferencesHandlers.layer.pipe(
      Layer.provideMerge(PreferencesHandlers.projectionLayer),
    ),
    changes: Effect.map(PreferencesHandlers.Projection, (values) =>
      SubscriptionRef.changes(values).pipe(Stream.map(() => undefined)),
    ),
  })
