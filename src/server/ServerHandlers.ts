import * as Layer from "effect/Layer"
import { BookmarksServerHandlers } from "../bookmarks/BookmarksServer.ts"
import { CharacterServerHandlers } from "../character/CharacterServer.ts"
import { PreferencesServerHandlers } from "../preferences/PreferencesServer.ts"

/** Implement the mutation handler services required by the application definition. */
export const ServerHandlers = Layer.mergeAll(
  CharacterServerHandlers,
  PreferencesServerHandlers,
  BookmarksServerHandlers,
)
