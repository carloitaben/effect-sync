import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import * as Schema from "effect/Schema"
import { OutfitRow } from "../src/character/Character.ts"
import { CharacterDescriptor } from "../src/character/CharacterDescriptor.ts"
import { Outfit, OutfitId } from "../src/character/Outfit.ts"

const encode = Schema.encodeSync(SchemaBinary.toCodec(OutfitRow.payload))
const formalId = Schema.decodeSync(OutfitId)("formal")
const otherId = Schema.decodeSync(OutfitId)("different-id")
const ExtraKey = Schema.Struct({
  characterId: Schema.String,
  id: OutfitId,
  forgedCharacterId: Schema.optionalKey(Schema.String),
})
const ExtraOutfitPayload = Schema.Union([
  Schema.TaggedStruct("set", {
    row: Schema.Struct({
      ...Outfit.fields,
      forgedId: Schema.optionalKey(Schema.String),
    }),
  }),
  Schema.TaggedStruct("patch", {
    key: ExtraKey,
    fields: Schema.Struct({
      name: Schema.optionalKey(Schema.String),
      characterId: Schema.optionalKey(Schema.String),
      id: Schema.optionalKey(OutfitId),
    }),
  }),
  Schema.TaggedStruct("remove", { key: ExtraKey }),
])
const encodeWithExtras = Schema.encodeSync(
  SchemaBinary.toCodec(ExtraOutfitPayload),
)
const decodeNative = Schema.decodeSync(SchemaBinary.toCodec(OutfitRow.payload))

const entry = (payload: typeof OutfitRow.payload.Type, primaryKey: string) => ({
  event: OutfitRow.tag,
  primaryKey,
  payload: encode(payload),
})

describe("outfit server validation", () => {
  it.live("binds every operation to its composite key and parent store", () =>
    Effect.gen(function* () {
      const key = {
        characterId: "fox",
        id: formalId,
      }
      const validSet = OutfitRow.set({ ...key, name: "Formal" })
      const validPatch = OutfitRow.patch(key, { name: "New name" })
      const validRemove = OutfitRow.remove(key)
      const operations = [validSet, validPatch, validRemove]

      for (const operation of operations) {
        const valid = yield* CharacterDescriptor.validateEntry(
          entry(operation.payload, OutfitRow.primaryKey(operation.payload)),
          "fox",
        )
        expect(valid).toBe(true)
      }

      const wrongParent = yield* CharacterDescriptor.validateEntry(
        entry(validSet.payload, OutfitRow.primaryKey(validSet.payload)),
        "other",
      )
      expect(wrongParent).toBe(false)
      const wrongKey = yield* CharacterDescriptor.validateEntry(
        entry(validPatch.payload, "wrong-key"),
        "fox",
      )
      expect(wrongKey).toBe(false)

      const forged = [
        {
          _tag: "set" as const,
          row: {
            characterId: "fox",
            id: formalId,
            name: "Forged",
            forgedId: "other-id",
          },
        },
        {
          _tag: "patch" as const,
          key: { ...key, forgedCharacterId: "wolf" },
          fields: {
            name: "Attempted move",
            characterId: "wolf",
            id: otherId,
          },
        },
        {
          _tag: "remove" as const,
          key: { ...key, forgedCharacterId: "wolf" },
        },
      ]
      for (const payload of forged) {
        const wirePayload = encodeWithExtras(payload)
        const decoded = decodeNative(wirePayload)
        const valid = yield* CharacterDescriptor.validateEntry(
          {
            event: OutfitRow.tag,
            primaryKey: OutfitRow.primaryKey(payload),
            payload: wirePayload,
          },
          "fox",
        )
        expect(valid).toBe(true)
        if (payload._tag === "set")
          expect(decoded).toEqual({
            _tag: "set",
            row: { characterId: "fox", id: formalId, name: "Forged" },
          })
        if (payload._tag === "patch")
          expect(decoded).toEqual({
            _tag: "patch",
            key,
            fields: { name: "Attempted move" },
          })
        if (payload._tag === "remove")
          expect(decoded).toEqual({ _tag: "remove", key })
      }

      const forgedSet = encodeWithExtras({
        _tag: "set",
        row: {
          characterId: "wolf",
          id: formalId,
          name: "Wrong parent",
          forgedId: "another",
        },
      })
      const wrongSet = yield* CharacterDescriptor.validateEntry(
        {
          event: OutfitRow.tag,
          primaryKey: OutfitRow.primaryKey(decodeNative(forgedSet)),
          payload: forgedSet,
        },
        "fox",
      )
      expect(wrongSet).toBe(false)
    }),
  )
})
