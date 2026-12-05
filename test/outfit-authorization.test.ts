import { describe, expect, it } from "@effect/vitest"
import * as DateTime from "effect/DateTime"
import * as Effect from "effect/Effect"
import { SchemaBinary } from "effect/encoding"
import { EventJournal } from "effect/eventlog"
import * as Schema from "effect/Schema"
import { OutfitRow, storeIdFor } from "../src/character/Character.ts"
import { OutfitId } from "../src/character/Outfit.ts"
import { identities, outfitProjection } from "../src/server/db/schema.ts"
import { setup } from "./setup.ts"

const codec = SchemaBinary.toCodec(OutfitRow.payload)
const outfitId = Schema.decodeSync(OutfitId)("formal")
const otherOutfitId = Schema.decodeSync(OutfitId)("other-outfit")
const key = { characterId: "fox", id: outfitId }
const ForgedPatch = Schema.TaggedStruct("patch", {
  key: Schema.Struct({
    characterId: Schema.String,
    id: OutfitId,
  }),
  fields: Schema.Struct({
    name: Schema.optionalKey(Schema.String),
    characterId: Schema.optionalKey(Schema.String),
    id: Schema.optionalKey(OutfitId),
  }),
})
const encodeForgedPatch = Schema.encodeSync(SchemaBinary.toCodec(ForgedPatch))

const eventEntry = (
  payload: typeof OutfitRow.payload.Type,
  primaryKey?: string,
) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe(),
    event: OutfitRow.tag,
    primaryKey: primaryKey ?? OutfitRow.primaryKey(payload),
    payload: Schema.encodeSync(codec)(payload),
  })

describe("outfit server authorization", () => {
  it.live("requires a writable role and matching parent and derived key", () =>
    Effect.gen(function* () {
      const { server } = yield* setup
      const users = [
        ["owner-device", "alice"],
        ["editor-device", "bob"],
        ["viewer-device", "charlie"],
      ] as const
      const publicKeys = users.map(([publicKey]) => publicKey)
      yield* server.current.db.insert(identities).values(
        users.map(([publicKey, userId]) => ({
          publicKey,
          userId,
          signingPublicKey: "test",
          createdAt: DateTime.toDateUtc(DateTime.makeUnsafe(0)),
        })),
      )
      const authorize = (publicKey: string, entry: EventJournal.Entry) =>
        server.current.authorization.authorizeWrite({
          publicKey,
          storeId: storeIdFor("fox"),
          entries: [entry],
        })
      const set = OutfitRow.set({ ...key, name: "Formal" })
      const patch = OutfitRow.patch(key, { name: "Changed" })
      const remove = OutfitRow.remove(key)

      for (const publicKey of publicKeys.slice(0, 2)) {
        yield* authorize(publicKey, eventEntry(set.payload))
        yield* authorize(publicKey, eventEntry(patch.payload))
        yield* authorize(publicKey, eventEntry(remove.payload))
      }

      for (const payload of [set.payload, patch.payload, remove.payload]) {
        const viewer = yield* Effect.result(
          authorize("viewer-device", eventEntry(payload)),
        )
        expect(viewer._tag).toBe("Failure")
      }

      for (const operation of [set.payload, patch.payload, remove.payload]) {
        const wrongParentOperation =
          operation._tag === "set"
            ? OutfitRow.set({ ...key, characterId: "wolf", name: "Wrong" })
                .payload
            : operation._tag === "patch"
              ? OutfitRow.patch(
                  { ...key, characterId: "wolf" },
                  { name: "Wrong" },
                ).payload
              : OutfitRow.remove({ ...key, characterId: "wolf" }).payload
        const wrongParent = yield* Effect.result(
          authorize("owner-device", eventEntry(wrongParentOperation)),
        )
        expect(wrongParent._tag).toBe("Failure")

        const wrongKey = yield* Effect.result(
          authorize("owner-device", eventEntry(operation, "forged-key")),
        )
        expect(wrongKey._tag).toBe("Failure")
      }
    }),
  )

  it.live(
    "does not apply forged cross-character keys to existing projections",
    () =>
      Effect.gen(function* () {
        const { server } = yield* setup
        yield* server.current.db.insert(identities).values({
          publicKey: "owner-device",
          userId: "alice",
          signingPublicKey: "test",
          createdAt: DateTime.toDateUtc(DateTime.makeUnsafe(0)),
        })
        yield* server.current.db.insert(outfitProjection).values([
          { characterId: "fox", id: "formal", name: "Fox stable" },
          { characterId: "wolf", id: "formal", name: "Wolf stable" },
        ])

        const payload = {
          _tag: "patch" as const,
          key,
          fields: {
            name: "Forged",
            characterId: "wolf",
            id: otherOutfitId,
          },
        }
        const entry = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe(),
          event: OutfitRow.tag,
          primaryKey: OutfitRow.primaryKey(OutfitRow.patch(key, {}).payload),
          payload: encodeForgedPatch(payload),
        })
        const authorization = yield* Effect.result(
          server.current.authorization.authorizeWrite({
            publicKey: "owner-device",
            storeId: storeIdFor("wolf"),
            entries: [entry],
          }),
        )
        expect(authorization._tag).toBe("Failure")

        const rows = yield* server.current.db.select().from(outfitProjection)
        expect(rows).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              characterId: "fox",
              id: "formal",
              name: "Fox stable",
            }),
            expect.objectContaining({
              characterId: "wolf",
              id: "formal",
              name: "Wolf stable",
            }),
          ]),
        )
      }),
  )
})
