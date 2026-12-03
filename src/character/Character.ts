import * as Effect from "effect/Effect"
import {
  EventGroup,
  EventLog,
  EventLogMessage,
  EventRow,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as Y from "yjs"
import { Outfit } from "./Outfit.ts"

export const CharacterStatus = Schema.Literals(["draft", "active", "retired"])
export type CharacterStatus = typeof CharacterStatus.Type

export const Character = Schema.Struct({
  id: Schema.NonEmptyString,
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

export const OutfitRow = EventRow.make("OutfitRow.v1", {
  key: {
    fields: ["characterId", "id"],
    derive: ({ characterId, id }) => JSON.stringify([characterId, id]),
  },
  schema: Outfit,
  error: CharacterPersistenceError,
})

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
type CharacterDocumentedPayload = typeof CharacterDocumentUpdated.Type

export const CharacterEvents = EventGroup.empty
  .add(CharacterRow)
  .add(OutfitRow)
  .add({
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
).pipe(Layer.merge(EventRow.compaction(CharacterEvents, OutfitRow)))

/**
 * Merge contiguous document-update backlog entries into a Yjs replacement.
 * Register only on the unencrypted server backlog compactor; this writes a new
 * entry and is intentionally not safe for remote-history compaction.
 */
const CharacterDocumentEvents = EventGroup.empty.add({
  tag: "CharacterDocumentUpdated.v1" as const,
  primaryKey: (payload: CharacterDocumentedPayload) => payload.characterId,
  payload: CharacterDocumentUpdated,
})

export const CharacterDocumentCompaction = EventLog.groupCompaction(
  CharacterDocumentEvents,
  ({ entries, events, write, forward }) => {
    if (events.length < 2) {
      const first = entries[0]
      return first === undefined ? Effect.void : forward(first)
    }

    return Effect.gen(function* () {
      const updates = events.map((event) => {
        if (event._tag !== "CharacterDocumentUpdated.v1") {
          throw new Error("Unexpected event in character document compaction")
        }
        return event.payload.update
      })
      const first = events[0]
      if (first?._tag !== "CharacterDocumentUpdated.v1") {
        yield* Effect.forEach(entries, forward, { discard: true })
        return
      }
      const merged = yield* Effect.try({
        try: () => Y.mergeUpdates(updates),
        catch: () => ({ _tag: "YjsMergeFailure" as const }),
      }).pipe(
        Effect.catch(() =>
          Effect.logWarning("Yjs character update compaction failed").pipe(
            Effect.as(undefined),
          ),
        ),
      )
      if (merged === undefined) {
        yield* Effect.forEach(entries, forward, { discard: true })
        return
      }
      yield* write("CharacterDocumentUpdated.v1", {
        characterId: first.payload.characterId,
        update: merged,
      })
    })
  },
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
