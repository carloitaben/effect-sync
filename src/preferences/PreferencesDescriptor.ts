import * as ReplicaDescriptor from "../replication/ReplicaDescriptor.ts"
import {
  UserPreferenceEvents,
  UserPreferenceAssignment,
  PreferenceStore,
} from "./Preferences.ts"

export const PreferencesDescriptor = ReplicaDescriptor.make({
  events: UserPreferenceEvents,
  validateEntry: ({ event }) =>
    event._tag === UserPreferenceAssignment.tag && event.payload._tag === "set",
  store: PreferenceStore,
})
