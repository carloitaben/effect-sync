import { journalOnlyHandler } from "../replication/projection/MemoryProjection.ts"
import { UserPreferenceAssignment, WritePreference } from "./Preferences.ts"

export const PreferencesServerHandlers = WritePreference.toLayer(
  journalOnlyHandler(UserPreferenceAssignment),
)
