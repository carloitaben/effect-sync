import * as Schema from "effect/Schema"
import * as ReplicaDescriptor from "../replication/ReplicaDescriptor.ts"
import {
  UserPreferenceEvents,
  UserPreferenceAssignment,
  preferenceStoreIdFor,
  userIdFromPreferenceStoreId,
  preferencesJournalDatabaseFor,
} from "./Preferences.ts"

export const PreferencesDescriptor = ReplicaDescriptor.make({
  events: UserPreferenceEvents,
  validateEntry: ({ event }) =>
    event._tag === UserPreferenceAssignment.tag && event.payload._tag === "set",
  store: {
    keySchema: Schema.NonEmptyString,
    make: preferenceStoreIdFor,
    parse: userIdFromPreferenceStoreId,
    journalDatabase: preferencesJournalDatabaseFor,
  },
})
