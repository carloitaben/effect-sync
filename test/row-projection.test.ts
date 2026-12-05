import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { SchemaBinary } from "effect/encoding"
import { EventJournal, EventLogMessage, EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import { OutfitRow } from "../src/character/Character.ts"
import { Outfit, OutfitId } from "../src/character/Outfit.ts"
import { makeMapProjection } from "../src/replication/RowProjection.ts"

const characterId = "fox"
const outfitId = Schema.decodeSync(OutfitId)("formal")
const encode = Schema.encodeSync(SchemaBinary.toCodec(OutfitRow.payload))
const encodeKey = Schema.encodeSync(
  Schema.fromJsonString(Schema.Tuple([Schema.String, OutfitId])),
)

const entry = (
  msecs: number,
  payload: Schema.Schema.Type<typeof OutfitRow.payload>,
) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe({ msecs }),
    event: OutfitRow.tag,
    primaryKey: encodeKey([characterId, outfitId]),
    payload: encode(payload),
  })

describe("RowProjection", () => {
  it.live(
    "projects native composite-key EventRow operations and exposes reads only",
    () =>
      Effect.gen(function* () {
        const projection = yield* makeMapProjection<Outfit, string>((row) =>
          encodeKey([row.characterId, row.id]),
        )
        const key = { characterId, id: outfitId }
        const storeId = EventLogMessage.StoreId.make("character:fox")
        const set = EventRow.handler(OutfitRow, {
          set: projection.set,
          patch: (rowKey, fields) =>
            projection.patch(
              encodeKey([rowKey.characterId, rowKey.id]),
              fields,
            ),
          remove: (rowKey) =>
            projection.remove(encodeKey([rowKey.characterId, rowKey.id])),
        })
        const run = (
          msecs: number,
          payload: Schema.Schema.Type<typeof OutfitRow.payload>,
        ) =>
          set({
            storeId,
            entry: entry(msecs, payload),
            payload,
            conflicts: [],
          })

        const staleRow = { ...key, name: "Old", stale: true }
        yield* projection.set(staleRow)
        yield* run(1, OutfitRow.set({ ...key, name: "Formal" }).payload)
        const replaced = yield* projection.get(
          encodeKey([characterId, outfitId]),
        )
        expect(replaced).toEqual({ ...key, name: "Formal" })
        yield* run(2, OutfitRow.set({ ...key, name: "Travel" }).payload)
        const afterTravel = yield* projection.get(
          encodeKey([characterId, outfitId]),
        )
        expect(afterTravel).toEqual({
          ...key,
          name: "Travel",
        })

        yield* run(3, OutfitRow.patch(key, { name: "Missing patch" }).payload)
        const afterMissingPatch = yield* projection.all
        expect(afterMissingPatch).toHaveLength(1)
        yield* run(4, OutfitRow.patch(key, { name: "Evening" }).payload)
        const afterEvening = yield* projection.get(
          encodeKey([characterId, outfitId]),
        )
        expect(afterEvening).toEqual({
          ...key,
          name: "Evening",
        })

        yield* run(5, OutfitRow.remove(key).payload)
        yield* run(6, OutfitRow.remove(key).payload)
        const afterRemovals = yield* projection.all
        expect(afterRemovals).toEqual([])

        const viewKeys = Object.keys(projection.view).sort()
        expect(viewKeys).toEqual(["all", "changes", "get"])
        expect(projection.view.changes).toBeDefined()
      }),
  )

  it.live("keeps projections independent", () =>
    Effect.gen(function* () {
      const makeProjection = () =>
        makeMapProjection((row: { readonly id: string }) => row.id)
      const first = yield* makeProjection()
      const second = yield* makeProjection()
      yield* first.set({ id: "one" })
      const firstRows = yield* first.all
      expect(firstRows).toEqual([{ id: "one" }])
      const secondRows = yield* second.all
      expect(secondRows).toEqual([])
    }),
  )
})
