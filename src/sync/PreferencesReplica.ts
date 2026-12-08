import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Stream from "effect/Stream"
import { PreferenceProjectionRuntime } from "../preferences/PreferenceRuntime.ts"
import * as PreferenceRuntime from "../preferences/PreferenceRuntime.ts"
import {
  PreferencesDefinition,
  UserPreferenceCompaction,
} from "../preferences/Preferences.ts"
import { PreferencesDescriptor } from "../preferences/PreferencesDescriptor.ts"
import * as PreferencesHandlers from "../preferences/PreferencesHandlers.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import { replayAll, replayNothing } from "../replication/JournalReplay.ts"
import * as Mutation from "../replication/Mutation.ts"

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

/** The account/runtime binding did not provide its projection owner. */
class PreferencesProjectionUnavailable extends Data.TaggedError(
  "PreferencesProjectionUnavailable",
)<{}> {
  override readonly message =
    "persistent preferences require the account projection owner from the account runtime"
}

const persistentRuntime = Layer.effect(
  PreferenceProjectionRuntime,
  Effect.gen(function* () {
    const bound = yield* BrowserReplica.BoundOwner
    const projection = bound.account.projection
    if (projection === undefined)
      return yield* new PreferencesProjectionUnavailable()
    return yield* PreferenceRuntime.make({
      account: bound.account.userId,
      owner: projection,
      platform: bound.account.platform,
    })
  }),
)

/**
 * Resource locals for the persistent vertical. `afterApply` stays a no-op: it
 * runs inside the EventLog handler, before the journal commit. `afterWrite`
 * runs after the native durable commit and awaits materialization.
 */
const persistentLocals = persistentRuntime.pipe(
  Layer.flatMap((context) => {
    const runtime = Context.get(context, PreferenceProjectionRuntime)
    return Layer.merge(
      Layer.succeedContext(context),
      Mutation.clientLifecycleLayer({
        afterApply: () => Effect.void,
        afterWrite: () => runtime.afterWrite,
      }),
    )
  }),
)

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
  BrowserReplica.layer(BrowserReplica.accountResource(layerOwner, resource), {
    name: resource.name,
    definition: PreferencesDefinition,
    locals: persistentLocals,
    handlers: PreferencesHandlers.persistentLayer,
    changes: PreferencesHandlers.persistentChanges,
    // Explicit assignments are derived from the durable journal into the
    // account projection; a cold start never replays them into memory.
    replay: replayNothing,
  })
