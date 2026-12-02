import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventLog, EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  type UserPreferenceSetting,
  UserPreferenceAssignment,
  UserPreferenceCompaction,
  userPreferenceDefaults,
} from "../preferences/Preferences.ts"
import { PreferencesDescriptor } from "../preferences/PreferencesDescriptor.ts"
import { make as makeDefinition } from "../replication/ReplicaDefinition.ts"
import type { ReplicaDefinitionRuntime } from "../replication/ReplicaDefinition.ts"

type Preferences = typeof userPreferenceDefaults

class PreferencesReplicaError extends Schema.TaggedError<
  PreferencesReplicaError,
  { readonly brand: unique symbol }
>()("PreferencesReplicaError", {
  operation: Schema.Literals(["open", "sync"]),
  message: Schema.String,
  cause: Schema.Unknown,
}) {}

const mapReplicaError = <A, E, R>(
  operation: PreferencesReplicaError["operation"],
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, PreferencesReplicaError, R> =>
  effect.pipe(
    Effect.mapError(
      (error) =>
        new PreferencesReplicaError({
          operation,
          message: error instanceof Error ? error.message : String(error),
          cause: error,
        }),
    ),
  )

export interface PreferencesProjectionService {
  readonly get: (setting: UserPreferenceSetting) => Effect.Effect<boolean>
  readonly changes: Stream.Stream<Preferences>
  readonly set: (
    setting: UserPreferenceSetting,
    value: boolean,
  ) => Effect.Effect<void, PreferencesReplicaError>
}

export class PreferencesProjection extends Context.Service<
  PreferencesProjection,
  PreferencesProjectionService
>()("PreferencesReplica/PreferencesProjection") {}

class Projection extends Context.Service<
  Projection,
  SubscriptionRef.SubscriptionRef<Preferences>
>()("PreferencesReplica/Projection") {}

const projectionLayer = Layer.effect(
  Projection,
  SubscriptionRef.make<Preferences>(userPreferenceDefaults),
)

const serviceLayer = Layer.effect(
  PreferencesProjection,
  Effect.gen(function* () {
    const values = yield* Projection
    const client = yield* EventLog.makeClient(
      EventLog.schema(PreferencesDescriptor.events),
    )
    return {
      get: (setting) =>
        Effect.map(SubscriptionRef.get(values), (current) => current[setting]),
      changes: SubscriptionRef.changes(values),
      set: (setting, value) =>
        mapReplicaError(
          "sync",
          client(UserPreferenceAssignment.set({ setting, value })),
        ),
    } satisfies PreferencesProjectionService
  }),
)

const handlerLayer = (runtime: ReplicaDefinitionRuntime) =>
  Layer.unwrap(
    Effect.map(Projection, (values) =>
      EventLog.group(PreferencesDescriptor.events, (group) =>
        group.handle("UserPreferenceAssignment.v1", (options) =>
          runtime.handle(
            options.entry,
            EventRow.handler(UserPreferenceAssignment, {
              set: (row) =>
                SubscriptionRef.update(values, (current) => ({
                  ...current,
                  [row.setting]: row.value,
                })),
              patch: (setting, fields) =>
                fields.value === undefined
                  ? Effect.void
                  : SubscriptionRef.update(values, (current) => ({
                      ...current,
                      [setting]: fields.value,
                    })),
              remove: (setting) =>
                SubscriptionRef.update(values, (current) => ({
                  ...current,
                  [setting]: userPreferenceDefaults[setting],
                })),
            })(options),
          ),
        ),
      ),
    ),
  )

export const definition = makeDefinition<
  string,
  typeof PreferencesDescriptor.events,
  PreferencesProjection,
  never,
  EventLog.EventLog
>({
  descriptor: PreferencesDescriptor,
  resourceKey: (userId) => userId,
  userId: (userId) => userId,
  identityStorageKey: (userId) => `preferences-eventlog-identity:${userId}`,
  compaction: UserPreferenceCompaction,
  layer: (_userId, runtime) =>
    Layer.merge(serviceLayer, handlerLayer(runtime)).pipe(
      Layer.provide(projectionLayer),
    ),
})
