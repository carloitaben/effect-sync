import {
  EventGroup,
  EventLog,
  EventLogMessage,
  EventRow,
} from "effect/eventlog"
import * as Schema from "effect/Schema"

export const CharacterStatus = Schema.Literals(["draft", "active", "retired"])
export type CharacterStatus = typeof CharacterStatus.Type

export const Character = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  species: Schema.String,
  status: CharacterStatus,
  isArchived: Schema.Boolean,
})
export type Character = typeof Character.Type

export class CharacterPersistenceError extends Schema.TaggedError<
  CharacterPersistenceError,
  { readonly brand: unique symbol }
>()("CharacterPersistenceError", { message: Schema.String }) {}

/**
 * Scalar fields, replicated with EventRow's per-field last-writer-wins.
 * The tag is versioned because persisted payloads outlive the code.
 */
export const CharacterRow = EventRow.make("CharacterRow.v1", {
  key: "id",
  schema: Character,
  error: CharacterPersistenceError,
})

/** One incremental Yjs update for the character's document (bio + backstory). */
export const CharacterDocumentUpdated = Schema.Struct({
  characterId: Character.fields.id,
  update: Schema.Uint8Array,
})

export const CharacterEvents = EventGroup.empty.add(CharacterRow).add({
  tag: "CharacterDocumentUpdated.v1",
  primaryKey: (payload) => payload.characterId,
  payload: CharacterDocumentUpdated,
})

export const CharacterLog = EventLog.schema(CharacterEvents)

/**
 * Built-in EventRow compaction, registered on client and server. Drops row entries that
 * newer ones shadow, in incoming remote batches (client) and in the backlog streamed to
 * subscribers (unencrypted server). Stored server history is never deleted. Yjs updates
 * are not compacted.
 */
export const CharacterCompaction = EventRow.compaction(
  CharacterEvents,
  CharacterRow,
)

/** One sync store per character. */
const CharacterStoreId = Schema.TemplateLiteralParser([
  "character:",
  Schema.NonEmptyString,
])
export type CharacterStoreIdSuffix = (typeof CharacterStoreId.Type)[1]

export const storeIdFor = (characterId: string) =>
  EventLogMessage.StoreId.make(`character:${characterId}`)

export const characterIdFromStoreId = (storeId: string): string | undefined => {
  const result = Schema.decodeUnknownOption(CharacterStoreId)(storeId)
  return result._tag === "Some" ? result.value[1] : undefined
}

export const DocumentFields = ["bio", "backstory"] as const
export type DocumentField = (typeof DocumentFields)[number]
