import { EventLogMessage } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as ReplicaDescriptor from "../replication/ReplicaDescriptor.ts"
import {
  CharacterEvents,
  CharacterRow,
  OutfitRow,
  characterIdFromStoreId,
} from "./Character.ts"

export const CharacterDescriptor = ReplicaDescriptor.make({
  events: CharacterEvents,
  validateEntry: ({ event, resourceKey: characterId }) => {
    if (event._tag === CharacterRow.tag) {
      const value = event.payload
      return (value._tag === "set" ? value.row.id : value.key) === characterId
    }
    if (event._tag === OutfitRow.tag) {
      const value = event.payload
      return (
        (value._tag === "set"
          ? value.row.characterId
          : value.key.characterId) === characterId
      )
    }
    if (event._tag === "CharacterDocumentUpdated.v1")
      return event.payload.characterId === characterId
    return false
  },
  store: {
    keySchema: Schema.NonEmptyString,
    make: (id: string) => EventLogMessage.StoreId.make(`character:${id}`),
    parse: characterIdFromStoreId,
    journalDatabase: (id: string) => `character-journal:${id}`,
  },
})
