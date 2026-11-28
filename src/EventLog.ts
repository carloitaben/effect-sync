import { EventLog } from "effect/eventlog"
import { CharacterEvents } from "./character/Character.ts"
import { UserPreferenceAssignment } from "./preferences/Preferences.ts"

/** Shared wire schema for character and account-preference stores. */
export const ApplicationEvents = CharacterEvents.add(UserPreferenceAssignment)
export const ApplicationLog = EventLog.schema(ApplicationEvents)
