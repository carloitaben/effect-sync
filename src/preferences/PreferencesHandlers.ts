import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  ReadPreferences,
  UserPreferenceAssignment,
  type UserPreferenceSetting,
  userPreferenceDefaults,
  WritePreference,
} from "./Preferences.ts"

const makeProjection = SubscriptionRef.make(userPreferenceDefaults)

export class Projection extends Context.Service<
  Projection,
  Effect.Success<typeof makeProjection>
>()("Preferences/Projection") {}

export const projectionLayer = Layer.effect(Projection, makeProjection)

const readPreferences = ReadPreferences.toLayer(
  Effect.map(Projection, (values) => () => SubscriptionRef.get(values)),
)

const writePreference = WritePreference.toLayer(
  Effect.map(Projection, (values) => {
    const assign = (setting: UserPreferenceSetting, value: boolean) =>
      SubscriptionRef.update(values, (current) => ({
        ...current,
        [setting]: value,
      }))

    return EventRow.handler(UserPreferenceAssignment, {
      set: (row) => assign(row.setting, row.value),
      patch: (setting, fields) =>
        fields.value === undefined
          ? Effect.void
          : assign(setting, fields.value),
      remove: (setting) => assign(setting, userPreferenceDefaults[setting]),
    })
  }),
)

export const layer = Layer.merge(writePreference, readPreferences)
