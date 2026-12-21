import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as Definition from "../replication/Definition.ts"
import * as Model from "../replication/Model.ts"
import * as Mutation from "../replication/Mutation.ts"
import { ProjectionReadError } from "../replication/projection/ProjectionReadError.ts"
import * as Query from "../replication/Query.ts"
import { prefixedStore } from "../replication/ReplicaDescriptor.ts"

export const UserPreferenceSetting = Schema.Literals([
  "showMatureContent",
  "blurSensitiveImages",
  "showUnlistedCharacters",
])
export type UserPreferenceSetting = typeof UserPreferenceSetting.Type

const PreferenceValues = Schema.Record(UserPreferenceSetting, Schema.Boolean)

/** The full preference record a read returns: persisted assignments over defaults. */
export type PreferenceValues = typeof PreferenceValues.Type

export const userPreferenceDefaults: PreferenceValues = {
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
  error: ProjectionReadError,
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

export const PreferenceStore = prefixedStore("preferences")
export const {
  make: preferenceStoreIdFor,
  parse: userIdFromPreferenceStoreId,
  journalDatabase: preferencesJournalDatabaseFor,
} = PreferenceStore
