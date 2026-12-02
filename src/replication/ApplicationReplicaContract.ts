import { BookmarksDescriptor } from "../bookmarks/BookmarksDescriptor.ts"
import { CharacterDescriptor } from "../character/CharacterDescriptor.ts"
import { PreferencesDescriptor } from "../preferences/PreferencesDescriptor.ts"

/** Browser-safe contract inventory. Server SQL and implementation layers stay separate. */
export const ApplicationReplicaContracts = {
  character: CharacterDescriptor,
  preferences: PreferencesDescriptor,
  bookmarks: BookmarksDescriptor,
} as const
