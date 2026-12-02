import * as Effect from "effect/Effect"
import { EventLog } from "effect/eventlog"
import * as Layer from "effect/Layer"
import { journalOnlyHandler } from "../replication/RowProjection.ts"
import type { ReplicaServerRegistration } from "../server/ReplicaServer.ts"
import {
  UserPreferenceCompaction,
  UserPreferenceAssignment,
  UserPreferenceEvents,
} from "./Preferences.ts"
import { PreferencesDescriptor } from "./PreferencesDescriptor.ts"

export const preferencesServer = (policy: {
  readonly exists: (id: string) => Effect.Effect<boolean>
  readonly authorizeRead: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean>
  readonly authorizeWrite: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean>
}): ReplicaServerRegistration<typeof UserPreferenceEvents> => ({
  descriptor: PreferencesDescriptor,
  validateEntries: (userId, entries) =>
    Effect.map(
      Effect.forEach(entries, (entry) =>
        PreferencesDescriptor.validateEntry(entry, userId),
      ),
      (valid) => valid.every(Boolean),
    ),
  exists: policy.exists,
  authorizeRead: policy.authorizeRead,
  authorizeWrite: policy.authorizeWrite,
})

const preferenceHandlers = EventLog.group(UserPreferenceEvents, (handlers) =>
  handlers.handle(
    UserPreferenceAssignment.tag,
    journalOnlyHandler(UserPreferenceAssignment),
  ),
)

export const PreferencesServerHandlers = Layer.mergeAll(
  preferenceHandlers,
  UserPreferenceCompaction,
)
