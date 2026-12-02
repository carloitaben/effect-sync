import { EventLogMessage } from "effect/eventlog"
import * as Schema from "effect/Schema"
import { makeReplicaDescriptor } from "../replication/ReplicaDescriptor.ts"
import {
  CharacterEvents,
  CharacterRow,
  OutfitRow,
  characterIdFromStoreId,
} from "./Character.ts"

export const CharacterDescriptor = makeReplicaDescriptor({
  events: CharacterEvents,
  validateEntry: (_entry, decoded, characterId) => {
    if (decoded._tag === CharacterRow.tag) {
      const value = decoded.payload
      return (value._tag === "set" ? value.row.id : value.key) === characterId
    }
    if (decoded._tag === OutfitRow.tag) {
      const value = decoded.payload
      return (
        (value._tag === "set"
          ? value.row.characterId
          : value.key.characterId) === characterId
      )
    }
    if (decoded._tag === "CharacterDocumentUpdated.v1")
      return decoded.payload.characterId === characterId
    return false
  },
  store: {
    keySchema: Schema.NonEmptyString,
    make: (id: string) => EventLogMessage.StoreId.make(`character:${id}`),
    parse: characterIdFromStoreId,
    journalDatabase: (id: string) => `character-journal:${id}`,
  },
})
