import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { SchemaBinary } from "effect/encoding"
import {
  EventJournal,
  EventLog,
  EventLogMessage,
  EventRow,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import {
  CharacterCompaction,
  CharacterRow,
  OutfitRow,
} from "../src/character/Character.ts"
import { OutfitId } from "../src/character/Outfit.ts"

const outfitId = Schema.decodeSync(OutfitId)("formal")
const encodeOutfit = Schema.encodeSync(SchemaBinary.toCodec(OutfitRow.payload))
const encodeCharacter = Schema.encodeSync(
  SchemaBinary.toCodec(CharacterRow.payload),
)

const entry = (
  msecs: number,
  event: string,
  primaryKey: string,
  payload: Uint8Array,
) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe({ msecs }),
    event,
    primaryKey,
    payload,
  })

const replayOutfits = (entries: ReadonlyArray<EventJournal.Entry>) =>
  Effect.gen(function* () {
    const rows = new Map<
      string,
      { characterId: string; id: typeof outfitId; name: string }
    >()
    const handler = EventRow.handler(OutfitRow, {
      set: (row) =>
        Effect.sync(() =>
          rows.set(JSON.stringify([row.characterId, row.id]), row),
        ),
      patch: (key, fields) =>
        Effect.sync(() => {
          const compositeKey = JSON.stringify([key.characterId, key.id])
          const row = rows.get(compositeKey)
          if (row !== undefined) rows.set(compositeKey, { ...row, ...fields })
        }),
      remove: (key) =>
        Effect.sync(() =>
          rows.delete(JSON.stringify([key.characterId, key.id])),
        ),
    })
    for (const item of entries) {
      if (item.event !== OutfitRow.tag) continue
      const payload = yield* Schema.decodeUnknownEffect(
        SchemaBinary.toCodec(OutfitRow.payload),
      )(item.payload)
      yield* handler({
        storeId: EventLogMessage.StoreId.make("character:all"),
        entry: item,
        payload,
        conflicts: [],
      })
    }
    return [...rows.values()].sort((a, b) =>
      a.characterId.localeCompare(b.characterId),
    )
  })

const compact = (
  layer: Layer.Layer<never, never, EventLog.Registry>,
  events: ReadonlyArray<EventJournal.Entry>,
  select: (registry: EventLog.Registry["Service"]) => string,
) =>
  Effect.gen(function* () {
    const context = yield* Layer.build(EventLog.layerRegistry)
    const registry = Context.get(context, EventLog.Registry)
    const kept: Array<EventJournal.Entry> = []
    yield* Layer.build(
      layer.pipe(Layer.provide(Layer.succeed(EventLog.Registry, registry))),
    )
    const compactor = registry.compactors.get(select(registry))
    if (compactor !== undefined) {
      yield* compactor.effect({
        entries: events,
        write: (item) => Effect.sync(() => kept.push(item)),
      })
    }
    return { registry, kept }
  })

describe("CharacterCompaction", () => {
  it.live(
    "registers both native row compactors and leaves document events alone",
    () =>
      Effect.gen(function* () {
        const { registry } = yield* compact(
          CharacterCompaction,
          [],
          () => OutfitRow.tag,
        )
        expect(registry.compactors.has(CharacterRow.tag)).toBe(true)
        expect(registry.compactors.has(OutfitRow.tag)).toBe(true)
        expect(registry.compactors.has("CharacterDocumentUpdated.v1")).toBe(
          false,
        )
      }),
  )

  it.live(
    "compacts OutfitRow by composite key, preserving replay results and unrelated events",
    () =>
      Effect.gen(function* () {
        const foxKey = JSON.stringify(["fox", outfitId])
        const owlKey = JSON.stringify(["owl", outfitId])
        const events = [
          entry(
            1,
            OutfitRow.tag,
            foxKey,
            encodeOutfit(
              OutfitRow.set({ characterId: "fox", id: outfitId, name: "Old" })
                .payload,
            ),
          ),
          entry(
            2,
            OutfitRow.tag,
            foxKey,
            encodeOutfit(
              OutfitRow.patch(
                { characterId: "fox", id: outfitId },
                { name: "Middle" },
              ).payload,
            ),
          ),
          entry(
            3,
            OutfitRow.tag,
            foxKey,
            encodeOutfit(
              OutfitRow.patch(
                { characterId: "fox", id: outfitId },
                { name: "New" },
              ).payload,
            ),
          ),
          entry(
            4,
            OutfitRow.tag,
            owlKey,
            encodeOutfit(
              OutfitRow.set({ characterId: "owl", id: outfitId, name: "Other" })
                .payload,
            ),
          ),
          entry(
            5,
            CharacterRow.tag,
            "fox",
            encodeCharacter(
              CharacterRow.set({
                id: "fox",
                name: "Fox",
                species: "fox",
                status: "active",
                isArchived: false,
              }).payload,
            ),
          ),
          entry(6, "CharacterDocumentUpdated.v1", "fox", new Uint8Array([1])),
        ]
        const { kept } = yield* compact(
          CharacterCompaction,
          events,
          () => OutfitRow.tag,
        )
        expect(kept).toEqual([
          events[0],
          events[2],
          events[3],
          events[4],
          events[5],
        ])
        expect(yield* replayOutfits(events)).toEqual(yield* replayOutfits(kept))
        const latestPatchEntry = kept[1]
        if (latestPatchEntry === undefined) {
          throw new Error("Expected the latest outfit patch to be retained")
        }
        const lastOutfitOp = yield* Schema.decodeUnknownEffect(
          SchemaBinary.toCodec(OutfitRow.payload),
        )(latestPatchEntry.payload)
        expect(lastOutfitOp).toEqual(
          OutfitRow.patch({ characterId: "fox", id: outfitId }, { name: "New" })
            .payload,
        )

        const characterEntries = [
          entry(
            7,
            CharacterRow.tag,
            "fox",
            encodeCharacter(
              CharacterRow.set({
                id: "fox",
                name: "Older",
                species: "fox",
                status: "draft",
                isArchived: false,
              }).payload,
            ),
          ),
          entry(
            8,
            CharacterRow.tag,
            "fox",
            encodeCharacter(
              CharacterRow.set({
                id: "fox",
                name: "Fox",
                species: "fox",
                status: "active",
                isArchived: false,
              }).payload,
            ),
          ),
        ]
        const compactedCharacter = yield* compact(
          CharacterCompaction,
          characterEntries,
          () => CharacterRow.tag,
        )
        expect(compactedCharacter.kept).toEqual([characterEntries[1]])
      }),
  )
})
