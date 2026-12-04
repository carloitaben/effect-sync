import { journalOnlyHandler } from "../replication/RowProjection.ts"
import { UserPreferenceAssignment, WritePreference } from "./Preferences.ts"

export const PreferencesServerHandlers = WritePreference.toLayer(
  journalOnlyHandler(UserPreferenceAssignment),
)
