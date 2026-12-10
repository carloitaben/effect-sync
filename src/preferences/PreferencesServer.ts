import * as Mutation from "../replication/Mutation.ts"
import { UserPreferenceAssignment, WritePreference } from "./Preferences.ts"

export const PreferencesServerHandlers = WritePreference.toLayer(
  Mutation.journalOnlyHandler(UserPreferenceAssignment),
)
