import { EventGroup, EventLogMessage, EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"

export const UserPreferenceSetting = Schema.Literals([
  "showMatureContent",
  "blurSensitiveImages",
  "showUnlistedCharacters",
])
export type UserPreferenceSetting = typeof UserPreferenceSetting.Type

export const userPreferenceDefaults: Readonly<
  Record<UserPreferenceSetting, boolean>
> = {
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

/** Event group for the account-scoped preferences EventLog runtime. */
export const UserPreferenceEvents = EventGroup.empty.add(
  UserPreferenceAssignment,
)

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
