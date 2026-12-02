import * as Schema from "effect/Schema"
import { makeReplicaDescriptor } from "../replication/ReplicaDescriptor.ts"
import {
  UserPreferenceEvents,
  UserPreferenceAssignment,
  preferenceStoreIdFor,
  userIdFromPreferenceStoreId,
  preferencesJournalDatabaseFor,
} from "./Preferences.ts"

export const PreferencesDescriptor = makeReplicaDescriptor({
  events: UserPreferenceEvents,
  validateEntry: (_entry, decoded) =>
    decoded._tag === UserPreferenceAssignment.tag &&
    decoded.payload._tag === "set",
  store: {
    keySchema: Schema.NonEmptyString,
    make: preferenceStoreIdFor,
    parse: userIdFromPreferenceStoreId,
    journalDatabase: preferencesJournalDatabaseFor,
  },
})
