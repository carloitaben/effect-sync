import { expect, it } from "@effect/vitest"
import * as Y from "yjs"

const enabled = process.env.RUN_YJS_MERGE_FANOUT_BENCH === "1"
const sizes = [100, 1_000, 10_000]
const fanouts = [2, 16, 64]
const warmups = 1
const samples = 5

const elapsed = (start: bigint) => Number(process.hrtime.bigint() - start) / 1e6

const mergeTree = (updates: Array<Uint8Array>, fanout: number) => {
  let level = updates
  while (level.length > 1) {
    const next: Array<Uint8Array> = []
    for (let i = 0; i < level.length; i += fanout)
      next.push(Y.mergeUpdates(level.slice(i, i + fanout)))
    level = next
  }
  return level[0]!
}

const median = (values: Array<number>) => {
  const sorted = [...values].sort((a, b) => a - b)
  return sorted[Math.floor(sorted.length / 2)]!
}

const summarize = (values: Array<number>) => ({
  medianMs: Number(median(values).toFixed(2)),
  minMs: Number(Math.min(...values).toFixed(2)),
  maxMs: Number(Math.max(...values).toFixed(2)),
})

it.runIf(enabled)("benchmarks Yjs merge fanout strategies", () => {
  const results: Array<Record<string, unknown>> = []

  for (const count of sizes) {
    const docs = [new Y.Doc(), new Y.Doc()]
    const updates: Array<Uint8Array> = []
    for (const [device, doc] of docs.entries()) {
      doc.on("update", (update: Uint8Array) => updates.push(update))
      for (let i = 0; i < count / docs.length; i++) {
        const text = doc.getText("bio")
        const position = text.length
        text.insert(position, `${device}${i % 10}`)
        if (position > 8) text.delete(0, 1)
      }
    }

    const strategies = [
      ["allAtOnce", (input: Array<Uint8Array>) => Y.mergeUpdates(input)],
      ...fanouts.map(
        (fanout) =>
          [
            `fanout${fanout}`,
            (input: Array<Uint8Array>) => mergeTree(input, fanout),
          ] as const,
      ),
    ] as const
    const strategyResults: Record<string, unknown> = {}
    let rawText: string | undefined
    let rawVector: Uint8Array | undefined

    for (const [name, merge] of strategies) {
      const timings: Array<number> = []
      let output: Uint8Array<ArrayBufferLike> = new Uint8Array()
      for (let i = 0; i < warmups + samples; i++) {
        const start = process.hrtime.bigint()
        output = merge(updates)
        const duration = elapsed(start)
        if (i >= warmups) timings.push(duration)
      }
      const replay = new Y.Doc()
      Y.applyUpdate(replay, output)
      if (rawText === undefined) {
        rawText = replay.getText("bio").toJSON()
        rawVector = Y.encodeStateVector(replay)
      } else {
        expect(replay.getText("bio").toJSON()).toBe(rawText)
        expect([...Y.encodeStateVector(replay)]).toEqual([...rawVector!])
      }
      strategyResults[name] = {
        ...summarize(timings),
        mergedBytes: output.byteLength,
      }
      replay.destroy()
    }

    const dependent = new Y.Doc()
    const text = dependent.getText("bio")
    text.insert(0, "causal")
    const parent = Y.encodeStateAsUpdate(dependent)
    const vector = Y.encodeStateVector(dependent)
    text.insert(6, " chain")
    const child = Y.encodeStateAsUpdate(dependent, vector)
    for (const [, merge] of strategies) {
      const replay = new Y.Doc()
      Y.applyUpdate(replay, merge([child, parent]))
      expect(replay.getText("bio").toJSON()).toBe("causal chain")
      replay.destroy()
    }

    results.push({
      updates: count,
      updateBytes: updates.reduce((sum, update) => sum + update.byteLength, 0),
      warmups,
      samples,
      strategies: strategyResults,
    })
    for (const doc of docs) doc.destroy()
    dependent.destroy()
  }

  console.log(
    JSON.stringify(
      {
        yjs: "13.6.33",
        node: process.version,
        platform: process.platform,
        arch: process.arch,
        memoryLimitBytes: requireMemoryLimit(),
        results,
      },
      null,
      2,
    ),
  )
})

const requireMemoryLimit = () => {
  const v8 = process.getBuiltinModule("node:v8")
  return v8?.getHeapStatistics().heap_size_limit
}
