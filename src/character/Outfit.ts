import * as Schema from "effect/Schema"

export const OutfitId = Schema.String.pipe(Schema.brand("OutfitId"))
export type OutfitId = typeof OutfitId.Type

export const Outfit = Schema.Struct({
  characterId: Schema.String,
  id: OutfitId,
  name: Schema.String,
})
export type Outfit = typeof Outfit.Type
