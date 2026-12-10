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
import * as Y from "yjs"
import {
  CharacterCompaction,
  CharacterDocumentCompaction,
  CharacterDocumentUpdated,
  CharacterRow,
  OutfitRow,
} from "../src/character/Character.ts"
import { OutfitId } from "../src/character/Outfit.ts"

const outfitId = Schema.decodeSync(OutfitId)("formal")
const encodeOutfit = Schema.encodeSync(SchemaBinary.toCodec(OutfitRow.payload))
const encodeCharacter = Schema.encodeSync(
  SchemaBinary.toCodec(CharacterRow.payload),
)
const encodeDocument = Schema.encodeSync(
  SchemaBinary.toCodec(CharacterDocumentUpdated),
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

  it.live("merges document backlog updates into one replacement", () =>
    Effect.gen(function* () {
      const doc = new Y.Doc()
      doc.getText("bio").insert(0, "replicated character")
      const update = Y.encodeStateAsUpdate(doc)
      const payload = yield* Schema.encodeUnknownEffect(
        SchemaBinary.toCodec(CharacterDocumentUpdated),
      )({ characterId: "fox", update })
      const source = [
        entry(20, "CharacterDocumentUpdated.v1", "fox", payload),
        entry(21, "CharacterDocumentUpdated.v1", "fox", payload),
      ]
      const { registry } = yield* compact(
        CharacterDocumentCompaction,
        [],
        () => "",
      )
      const compactor = registry.compactors.get("CharacterDocumentUpdated.v1")
      expect(compactor).toBeDefined()
      const kept: Array<EventJournal.Entry> = []
      yield* compactor!.effect({
        entries: source,
        write: (item) => Effect.sync(() => kept.push(item)),
      })
      expect(kept).toHaveLength(1)
      expect(kept[0]?.idString).not.toBe(source[0]?.idString)
      const decoded = yield* Schema.decodeUnknownEffect(
        SchemaBinary.toCodec(CharacterDocumentUpdated),
      )(kept[0]!.payload)
      const replayed = new Y.Doc()
      Y.applyUpdate(replayed, decoded.update)
      expect(replayed.getText("bio").toJSON()).toBe("replicated character")
      doc.destroy()
      replayed.destroy()
    }),
  )

  it.live("forwards every original entry when Yjs rejects a merge", () =>
    Effect.gen(function* () {
      const payload = yield* Schema.encodeUnknownEffect(
        SchemaBinary.toCodec(CharacterDocumentUpdated),
      )({ characterId: "fox", update: new Uint8Array([0xff, 0x00]) })
      const source = [
        entry(30, "CharacterDocumentUpdated.v1", "fox", payload),
        entry(31, "CharacterDocumentUpdated.v1", "fox", payload),
      ]
      const { registry } = yield* compact(
        CharacterDocumentCompaction,
        [],
        () => "",
      )
      const compactor = registry.compactors.get("CharacterDocumentUpdated.v1")
      expect(compactor).toBeDefined()
      const kept: Array<EventJournal.Entry> = []
      yield* compactor!.effect({
        entries: source.slice(0, 1),
        write: (item) => Effect.sync(() => kept.push(item)),
      })
      expect(kept).toEqual(source.slice(0, 1))
      kept.length = 0
      yield* compactor!.effect({
        entries: source,
        write: (item) => Effect.sync(() => kept.push(item)),
      })
      expect(kept).toEqual(source)
    }),
  )

  it.live(
    "merges large histories in bounded batches without changing replay",
    () =>
      Effect.gen(function* () {
        const doc = new Y.Doc()
        const updates: Array<Uint8Array> = []
        doc.on("update", (update: Uint8Array) => updates.push(update))
        for (let index = 0; index < 4_097; index++) {
          doc.getText("bio").insert(doc.getText("bio").length, "x")
        }
        const sourceUpdates = [...updates, updates[0]!, updates[1]!]
        const source = sourceUpdates.map((update, index) =>
          entry(
            index + 100,
            "CharacterDocumentUpdated.v1",
            "fox",
            encodeDocument({ characterId: "fox", update }),
          ),
        )
        const { registry } = yield* compact(
          CharacterDocumentCompaction,
          [],
          () => "",
        )
        const compactor = registry.compactors.get("CharacterDocumentUpdated.v1")
        const kept: Array<EventJournal.Entry> = []
        yield* compactor!.effect({
          entries: source,
          write: (item) => Effect.sync(() => kept.push(item)),
        })
        expect(kept).toHaveLength(1)
        const decoded = yield* Schema.decodeUnknownEffect(
          SchemaBinary.toCodec(CharacterDocumentUpdated),
        )(kept[0]!.payload)
        const rawReplay = new Y.Doc()
        const mergedReplay = new Y.Doc()
        for (const update of sourceUpdates) Y.applyUpdate(rawReplay, update)
        Y.applyUpdate(mergedReplay, decoded.update)
        expect(mergedReplay.getText("bio").toJSON()).toBe(
          rawReplay.getText("bio").toJSON(),
        )
        expect([...Y.encodeStateVector(mergedReplay)]).toEqual([
          ...Y.encodeStateVector(rawReplay),
        ])
        expect(source).toHaveLength(4_099)
        expect(kept[0]?.idString).not.toBe(source[0]?.idString)
        doc.destroy()
        rawReplay.destroy()
        mergedReplay.destroy()
      }),
  )

  it.live("forwards the full history when a later merge batch is invalid", () =>
    Effect.gen(function* () {
      const doc = new Y.Doc()
      doc.getText("bio").insert(0, "valid")
      const update = Y.encodeStateAsUpdate(doc)
      const validPayload = encodeDocument({ characterId: "fox", update })
      const invalidPayload = encodeDocument({
        characterId: "fox",
        update: new Uint8Array([0xff, 0x00]),
      })
      const source = Array.from({ length: 130 }, (_, index) =>
        entry(
          index + 10_000,
          "CharacterDocumentUpdated.v1",
          "fox",
          index === 129 ? invalidPayload : validPayload,
        ),
      )
      const { registry } = yield* compact(
        CharacterDocumentCompaction,
        [],
        () => "",
      )
      const compactor = registry.compactors.get("CharacterDocumentUpdated.v1")
      const kept: Array<EventJournal.Entry> = []
      yield* compactor!.effect({
        entries: source,
        write: (item) => Effect.sync(() => kept.push(item)),
      })
      expect(kept).toEqual(source)
      doc.destroy()
    }),
  )

  it.live(
    "resolves missing Yjs dependencies and keeps character keys separate",
    () =>
      Effect.gen(function* () {
        const parentDoc = new Y.Doc()
        parentDoc.getText("bio").insert(0, "parent")
        const parent = Y.encodeStateAsUpdate(parentDoc)
        const parentVector = Y.encodeStateVector(parentDoc)
        parentDoc.getText("bio").insert(6, "-child")
        const child = Y.encodeStateAsUpdate(parentDoc, parentVector)
        const concurrentDoc = new Y.Doc()
        concurrentDoc.getText("bio").insert(0, "parallel")
        const concurrent = Y.encodeStateAsUpdate(concurrentDoc)
        const source = [
          entry(
            40,
            "CharacterDocumentUpdated.v1",
            "fox",
            encodeDocument({ characterId: "fox", update: child }),
          ),
          entry(
            41,
            "CharacterDocumentUpdated.v1",
            "fox",
            encodeDocument({ characterId: "fox", update: concurrent }),
          ),
          entry(
            42,
            "CharacterDocumentUpdated.v1",
            "fox",
            encodeDocument({ characterId: "fox", update: parent }),
          ),
          entry(
            43,
            "CharacterDocumentUpdated.v1",
            "owl",
            encodeDocument({ characterId: "owl", update: concurrent }),
          ),
        ]
        const { registry } = yield* compact(
          CharacterDocumentCompaction,
          [],
          () => "",
        )
        const compactor = registry.compactors.get("CharacterDocumentUpdated.v1")
        expect(compactor).toBeDefined()
        const kept: Array<EventJournal.Entry> = []
        yield* compactor!.effect({
          entries: source,
          write: (item) => Effect.sync(() => kept.push(item)),
        })
        expect(kept).toHaveLength(2)
        const decoded = yield* Effect.forEach(kept, (item) =>
          Schema.decodeUnknownEffect(
            SchemaBinary.toCodec(CharacterDocumentUpdated),
          )(item.payload),
        )
        const byCharacter = new Map(
          decoded.map((payload) => [payload.characterId, payload.update]),
        )
        expect(byCharacter.size).toBe(2)
        const fox = new Y.Doc()
        Y.applyUpdate(fox, byCharacter.get("fox")!)
        expect(fox.getText("bio").toJSON()).toContain("parent-child")
        expect(fox.getText("bio").toJSON()).toContain("parallel")
        const owl = new Y.Doc()
        Y.applyUpdate(owl, byCharacter.get("owl")!)
        expect(owl.getText("bio").toJSON()).toBe("parallel")
        parentDoc.destroy()
        concurrentDoc.destroy()
        fox.destroy()
        owl.destroy()
      }),
  )
})
