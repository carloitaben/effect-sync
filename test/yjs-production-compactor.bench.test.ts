import { expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { SchemaBinary } from "effect/encoding"
import { EventJournal, EventLog } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as Y from "yjs"
import {
  CharacterDocumentCompaction,
  CharacterDocumentUpdated,
  UpdateCharacterDocument,
} from "../src/character/Character.ts"

const enabled = process.env.RUN_YJS_PRODUCTION_COMPACTOR_BENCH === "1"
const sizes = [100, 1_000, 10_000]
const warmups = 1
const samples = 3
const codec = SchemaBinary.toCodec(CharacterDocumentUpdated)
const encode = Schema.encodeSync(codec)
const decode = Schema.decodeUnknownSync(codec)
const tag = "CharacterDocumentUpdated.v1"

const elapsed = (start: bigint) => Number(process.hrtime.bigint() - start) / 1e6
const median = (values: Array<number>) =>
  [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]!
const summary = (values: Array<number>) => ({
  medianMs: Number(median(values).toFixed(2)),
  minMs: Number(Math.min(...values).toFixed(2)),
  maxMs: Number(Math.max(...values).toFixed(2)),
})

const originalCompaction = EventLog.groupCompaction(
  UpdateCharacterDocument.eventGroup,
  ({ entries, events, write, forward }) => {
    if (events.length < 2) {
      const first = entries[0]
      return first === undefined ? Effect.void : forward(first)
    }
    return Effect.gen(function* () {
      const updates = events.map((event) => {
        if (event._tag !== tag) throw new Error("Unexpected document event")
        return event.payload.update
      })
      const first = events[0]
      if (first?._tag !== tag) {
        yield* Effect.forEach(entries, forward, { discard: true })
        return
      }
      const merged = yield* Effect.try({
        try: () => Y.mergeUpdates(updates),
        catch: () => ({ _tag: "YjsMergeFailure" as const }),
      }).pipe(Effect.catch(() => Effect.succeed(undefined)))
      if (merged === undefined) {
        yield* Effect.forEach(entries, forward, { discard: true })
        return
      }
      yield* write(tag, {
        characterId: first.payload.characterId,
        update: merged,
      })
    })
  },
)

const makeCompactor = (layer: Layer.Layer<never, never, EventLog.Registry>) =>
  Effect.gen(function* () {
    const context = yield* Layer.build(EventLog.layerRegistry)
    const registry = Context.get(context, EventLog.Registry)
    yield* Layer.build(
      layer.pipe(Layer.provide(Layer.succeed(EventLog.Registry, registry))),
    )
    const compactor = registry.compactors.get(tag)
    if (compactor === undefined) throw new Error("Compactor was not registered")
    return compactor
  })

const makeEntries = (count: number) => {
  const docs = [new Y.Doc(), new Y.Doc()]
  const updates: Array<Uint8Array> = []
  for (const [device, doc] of docs.entries()) {
    doc.on("update", (update: Uint8Array) => updates.push(update))
    for (let index = 0; index < count / docs.length; index++) {
      const text = doc.getText("bio")
      const position = text.length
      text.insert(position, `${device}${index % 10}`)
      if (position > 8) text.delete(0, 1)
    }
  }
  const entries = updates.map(
    (update, index) =>
      new EventJournal.Entry({
        id: EventJournal.makeEntryIdUnsafe({ msecs: index + 1 }),
        event: tag,
        primaryKey: "fox",
        payload: encode({ characterId: "fox", update }),
      }),
  )
  docs.forEach((doc) => doc.destroy())
  return {
    entries,
    inputBytes: entries.reduce((sum, item) => sum + item.payload.byteLength, 0),
  }
}

type Compactor = NonNullable<
  ReturnType<EventLog.Registry["Service"]["compactors"]["get"]>
>

const runCompactor = (
  compactor: Compactor,
  entries: ReadonlyArray<EventJournal.Entry>,
) =>
  Effect.gen(function* () {
    const output: Array<EventJournal.Entry> = []
    yield* Effect.scoped(
      compactor.effect({
        entries,
        write: (entry: EventJournal.Entry) =>
          Effect.sync(() => output.push(entry)),
      }),
    )
    const docs = new Map<string, Y.Doc>()
    for (const entry of output) {
      const payload = decode(entry.payload)
      let doc = docs.get(payload.characterId)
      if (doc === undefined) {
        doc = new Y.Doc()
        docs.set(payload.characterId, doc)
      }
      Y.applyUpdate(doc, payload.update)
    }
    const result = [...docs].map(([id, doc]) => ({
      id,
      text: doc.getText("bio").toJSON(),
      vector: [...Y.encodeStateVector(doc)],
    }))
    docs.forEach((doc) => doc.destroy())
    return { output, result }
  })

it.runIf(enabled)(
  "benchmarks actual character backlog compaction",
  async () => {
    const current = await Effect.runPromise(
      Effect.scoped(makeCompactor(CharacterDocumentCompaction)),
    )
    const baseline = await Effect.runPromise(
      Effect.scoped(makeCompactor(originalCompaction)),
    )
    const results: Array<Record<string, unknown>> = []

    for (const count of sizes) {
      const { entries, inputBytes } = makeEntries(count)
      const strategies = [
        ["singleMerge", baseline],
        ["fanout64Production", current],
      ] as const
      let expected:
        | Array<{ id: string; text: string; vector: Array<number> }>
        | undefined
      const timings: Record<string, unknown> = {}
      for (const [name, compactor] of strategies) {
        const measured: Array<number> = []
        let output: Array<EventJournal.Entry> = []
        for (let run = 0; run < warmups + samples; run++) {
          const start = process.hrtime.bigint()
          const result = await Effect.runPromise(
            runCompactor(compactor, entries) as Effect.Effect<
              {
                output: Array<EventJournal.Entry>
                result: Array<{
                  id: string
                  text: string
                  vector: Array<number>
                }>
              },
              unknown,
              never
            >,
          )
          const duration = elapsed(start)
          output = result.output
          if (expected === undefined) expected = result.result
          else expect(result.result).toEqual(expected)
          if (run >= warmups) measured.push(duration)
        }
        timings[name] = {
          ...summary(measured),
          outputEntries: output.length,
          outputBytes: output.reduce(
            (sum, item) => sum + item.payload.byteLength,
            0,
          ),
        }
      }
      results.push({ updates: count, inputBytes, timings })
    }
    console.log(JSON.stringify({ warmups, samples, results }, null, 2))
  },
)
