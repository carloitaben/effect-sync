import * as Effect from "effect/Effect"
import { EventGroup, EventLog, EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as Y from "yjs"
import * as Definition from "../replication/Definition.ts"
import * as Model from "../replication/Model.ts"
import * as Mutation from "../replication/Mutation.ts"
import { ProjectionReadError } from "../replication/projection/ProjectionReadError.ts"
import * as Query from "../replication/Query.ts"
import { prefixedStore } from "../replication/ReplicaDescriptor.ts"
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

const OutfitKey = Schema.Struct({
  characterId: Outfit.fields.characterId,
  id: Outfit.fields.id,
})

const OutfitModel = Model.make("Outfit", {
  version: 1,
  key: OutfitKey,
  schema: Outfit,
})

export const OutfitRow = EventRow.make("OutfitRow.v1", {
  key: {
    fields: ["characterId", "id"],
    derive: ({ characterId, id }) => JSON.stringify([characterId, id]),
  },
  schema: OutfitModel.schema,
  error: CharacterPersistenceError,
})

const characterKey = "id"

const CharacterModel = Model.make("Character", {
  version: 1,
  key: Character.fields[characterKey],
  schema: Character,
})

/**
 * Scalar fields, replicated with EventRow's per-field last-writer-wins.
 * The tag is versioned because persisted payloads outlive the code.
 */
export const CharacterRow = EventRow.make("CharacterRow.v1", {
  key: characterKey,
  schema: CharacterModel.schema,
  error: CharacterPersistenceError,
})

/** One incremental Yjs update for the character's document (bio + backstory). */
export const CharacterDocumentUpdated = Schema.Struct({
  characterId: Character.fields.id,
  update: Schema.Uint8Array,
})
const CharacterDocumentEvent = {
  tag: "CharacterDocumentUpdated.v1" as const,
  primaryKey: (payload: typeof CharacterDocumentUpdated.Type) =>
    payload.characterId,
  payload: CharacterDocumentUpdated,
  success: Schema.Void,
  error: Schema.Never,
}

export const WriteCharacter = Mutation.make(CharacterRow.tag, {
  version: 1,
  event: CharacterRow,
})

export const WriteOutfit = Mutation.make(OutfitRow.tag, {
  version: 1,
  event: OutfitRow,
})

export const UpdateCharacterDocument = Mutation.make(
  CharacterDocumentEvent.tag,
  { version: 1, event: CharacterDocumentEvent },
)

export const ReadCharacter = Query.make("ReadCharacter", {
  success: Schema.Option(CharacterModel.schema),
  error: ProjectionReadError,
})

export const ReadCharacterInitialized = Query.make("ReadCharacterInitialized", {
  success: Schema.Boolean,
  error: ProjectionReadError,
})

export const ReadOutfit = Query.make("ReadOutfit", {
  payload: OutfitModel.key,
  success: Schema.UndefinedOr(OutfitModel.schema),
  error: ProjectionReadError,
})

export const ListOutfits = Query.make("ListOutfits", {
  success: Schema.Array(OutfitModel.schema),
  error: ProjectionReadError,
})

export const CharacterDefinition = Definition.make({
  version: 1,
  models: [CharacterModel, OutfitModel],
  mutations: [WriteCharacter, WriteOutfit, UpdateCharacterDocument],
  queries: [ReadCharacter, ReadCharacterInitialized, ReadOutfit, ListOutfits],
})

// The server descriptor and native row compactors take one EventGroup.
export const CharacterEvents = EventGroup.empty
  .add(CharacterRow)
  .add(OutfitRow)
  .add(CharacterDocumentEvent)

export const CharacterLog = Definition.eventLogSchema(CharacterDefinition)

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
export const CharacterDocumentCompaction = EventLog.groupCompaction(
  UpdateCharacterDocument.eventGroup,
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
        try: () => mergeCharacterUpdates(updates),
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

const CharacterUpdateMergeFanout = 64

const mergeCharacterUpdates = (updates: ReadonlyArray<Uint8Array>) => {
  let level = [...updates]
  while (level.length > CharacterUpdateMergeFanout) {
    const next: Array<Uint8Array> = []
    for (
      let index = 0;
      index < level.length;
      index += CharacterUpdateMergeFanout
    ) {
      next.push(
        Y.mergeUpdates(level.slice(index, index + CharacterUpdateMergeFanout)),
      )
    }
    level = next
  }
  return Y.mergeUpdates(level)
}

/** One sync store per character. */
export const CharacterStore = prefixedStore("character")
export const { make: storeIdFor, parse: characterIdFromStoreId } =
  CharacterStore

export const DocumentFields = ["bio", "backstory"] as const
export type DocumentField = (typeof DocumentFields)[number]
