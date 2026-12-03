import { describe, expect, it } from "@effect/vitest"
import { eq } from "drizzle-orm"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import { OutfitId } from "../src/character/Outfit.ts"
import { outfitProjection } from "../src/server/db/schema.ts"
import { check, eventually } from "./harness.ts"
import { setup } from "./setup.ts"

const formalId = Schema.decodeSync(OutfitId)("formal")

describe("outfit EventLog projection", () => {
  it.live("projects accepted create, edit, and delete with the server", () =>
    Effect.gen(function* () {
      const { server, open } = yield* setup
      const replica = yield* open("alice")
      const id = formalId

      yield* replica.setOutfit({
        characterId: "fox",
        id,
        name: "Formal",
      })
      const outfits = yield* replica.outfit.all
      expect(outfits).toEqual([{ characterId: "fox", id, name: "Formal" }])
      yield* eventually(
        Effect.gen(function* () {
          const [row] = yield* server.current.db
            .select()
            .from(outfitProjection)
            .where(eq(outfitProjection.characterId, "fox"))
          yield* check(() => expect(row?.name).toBe("Formal"))
        }),
      )

      yield* replica.patchOutfit(id, { name: "Travel" })
      yield* eventually(
        Effect.gen(function* () {
          const [row] = yield* server.current.db
            .select()
            .from(outfitProjection)
            .where(eq(outfitProjection.characterId, "fox"))
          yield* check(() => expect(row?.name).toBe("Travel"))
        }),
      )

      yield* replica.removeOutfit(id)
      yield* eventually(
        Effect.gen(function* () {
          const rows = yield* server.current.db
            .select()
            .from(outfitProjection)
            .where(eq(outfitProjection.characterId, "fox"))
          yield* check(() => expect(rows).toHaveLength(0))
        }),
      )
      const local = yield* replica.outfit.get(id)
      const remaining = yield* replica.outfit.all
      expect(local).toBeUndefined()
      expect(remaining).toEqual([])
      expect(outfits).toEqual([{ characterId: "fox", id, name: "Formal" }])
    }),
  )

  it.live("converges concurrent native field patches", () =>
    Effect.gen(function* () {
      const { server, open } = yield* setup
      const owner = yield* open("alice")
      yield* owner.setOutfit({
        characterId: "fox",
        id: formalId,
        name: "Original",
      })
      const editor = yield* open("bob")
      yield* eventually(
        Effect.gen(function* () {
          const outfit = yield* editor.outfit.get(formalId)
          yield* check(() => expect(outfit?.name).toBe("Original"))
        }),
      )

      yield* owner.disconnect
      yield* editor.disconnect
      yield* owner.patchOutfit(formalId, { name: "Owner edit" })
      yield* editor.patchOutfit(formalId, { name: "Editor edit" })
      yield* owner.connect
      yield* editor.connect

      yield* eventually(
        Effect.gen(function* () {
          const [row] = yield* server.current.db
            .select()
            .from(outfitProjection)
            .where(eq(outfitProjection.characterId, "fox"))
          const ownerView = yield* owner.outfit.get(formalId)
          const editorView = yield* editor.outfit.get(formalId)
          yield* check(() => {
            expect(["Owner edit", "Editor edit"]).toContain(row?.name)
            expect(ownerView?.name).toBe(row?.name)
            expect(editorView?.name).toBe(row?.name)
          })
        }),
      )
    }),
  )
})
