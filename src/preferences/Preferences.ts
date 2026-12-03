import { EventLogMessage, EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as Definition from "../replication/Definition.ts"
import * as Model from "../replication/Model.ts"
import * as Mutation from "../replication/Mutation.ts"
import * as Query from "../replication/Query.ts"

export const UserPreferenceSetting = Schema.Literals([
  "showMatureContent",
  "blurSensitiveImages",
  "showUnlistedCharacters",
])
export type UserPreferenceSetting = typeof UserPreferenceSetting.Type

const PreferenceValues = Schema.Record(UserPreferenceSetting, Schema.Boolean)

export const userPreferenceDefaults: typeof PreferenceValues.Type = {
  showMatureContent: false,
  blurSensitiveImages: true,
  showUnlistedCharacters: false,
}

/** One explicit assignment per preference, replicated independently with LWW. */
export const UserPreferenceAssignment = EventRow.make(
  "UserPreferenceAssignment.v1",
  {
    key: "setting",
    schema: Schema.Struct({
      setting: UserPreferenceSetting,
      value: Schema.Boolean,
    }),
  },
)

const PreferenceModel = Model.make("UserPreferenceAssignment", {
  version: 1,
  key: UserPreferenceAssignment.schema.fields.setting,
  schema: UserPreferenceAssignment.schema,
})

export const WritePreference = Mutation.make(UserPreferenceAssignment.tag, {
  version: 1,
  event: UserPreferenceAssignment,
})

export const ReadPreferences = Query.make("ReadPreferences", {
  success: PreferenceValues,
})

export const PreferencesDefinition = Definition.make({
  version: 1,
  models: [PreferenceModel],
  mutations: [WritePreference],
  queries: [ReadPreferences],
})

export const UserPreferenceEvents = WritePreference.eventGroup
export const UserPreferenceCompaction = EventRow.compaction(
  UserPreferenceEvents,
  UserPreferenceAssignment,
)

export const preferenceStoreIdFor = (userId: string) =>
  EventLogMessage.StoreId.make(`preferences:${userId}`)

const PreferenceStoreId = Schema.TemplateLiteralParser([
  "preferences:",
  Schema.NonEmptyString,
])
export type PreferenceStoreIdSuffix = (typeof PreferenceStoreId.Type)[1]

export const userIdFromPreferenceStoreId = (
  storeId: string,
): string | undefined => {
  const result = Schema.decodeUnknownOption(PreferenceStoreId)(storeId)
  return result._tag === "Some" ? result.value[1] : undefined
}

/** Separate namespace from character journals, including a character named "preferences". */
export const preferencesJournalDatabaseFor = (userId: string) =>
  `preferences-journal:${userId}`
