import { expect, it } from "@effect/vitest"
import * as Y from "yjs"

const enabled = process.env.RUN_YJS_REPLAY_BENCH === "1"
const sizes = [100, 1_000, 10_000]

const elapsed = (start: bigint) => Number(process.hrtime.bigint() - start) / 1e6

it.runIf(enabled)("benchmarks Yjs cold replay and merge", () => {
  const results: Array<Record<string, number>> = []

  for (const count of sizes) {
    const docs = [new Y.Doc(), new Y.Doc()]
    const updates: Array<Uint8Array> = []
    const generationStart = process.hrtime.bigint()
    for (const [device, doc] of docs.entries()) {
      doc.on("update", (update: Uint8Array) => updates.push(update))
      for (let i = 0; i < count / docs.length; i++) {
        const text = doc.getText("bio")
        const position = text.length
        text.insert(position, `${device}${i % 10}`)
        if (position > 8) text.delete(0, 1)
      }
    }
    const generationMs = elapsed(generationStart)

    const retainedBytes = updates.reduce(
      (sum, update) => sum + update.byteLength,
      0,
    )
    const mergeStart = process.hrtime.bigint()
    const merged = Y.mergeUpdates(updates)
    const mergeMs = elapsed(mergeStart)

    const raw = new Y.Doc()
    const rawStart = process.hrtime.bigint()
    for (const update of updates) Y.applyUpdate(raw, update)
    const rawReplayMs = elapsed(rawStart)

    const compacted = new Y.Doc()
    const compactStart = process.hrtime.bigint()
    Y.applyUpdate(compacted, merged)
    const compactReplayMs = elapsed(compactStart)
    expect(compacted.getText("bio").toJSON()).toBe(raw.getText("bio").toJSON())

    const dependent = new Y.Doc()
    const base = dependent.getText("bio")
    base.insert(0, "causal")
    const parent = Y.encodeStateAsUpdate(dependent)
    const vector = Y.encodeStateVector(dependent)
    base.insert(6, " chain")
    const child = Y.encodeStateAsUpdate(dependent, vector)
    const reordered = new Y.Doc()
    Y.applyUpdate(reordered, child)
    Y.applyUpdate(reordered, parent)
    const mergedReordered = new Y.Doc()
    Y.applyUpdate(mergedReordered, Y.mergeUpdates([child, parent]))
    expect(mergedReordered.getText("bio").toJSON()).toBe(
      reordered.getText("bio").toJSON(),
    )
    expect(mergedReordered.getText("bio").toJSON()).toBe("causal chain")

    const snapshotStart = process.hrtime.bigint()
    const snapshot = Y.encodeStateAsUpdate(compacted)
    const snapshotMs = elapsed(snapshotStart)
    results.push({
      updates: count,
      generationMs: Number(generationMs.toFixed(2)),
      updateBytesRetained: retainedBytes,
      mergedBytes: merged.byteLength,
      mergeMs: Number(mergeMs.toFixed(2)),
      rawReplayMs: Number(rawReplayMs.toFixed(2)),
      mergedReplayMs: Number(compactReplayMs.toFixed(2)),
      snapshotBytes: snapshot.byteLength,
      snapshotMs: Number(snapshotMs.toFixed(2)),
      heapUsedBytes: process.memoryUsage().heapUsed,
    })
    for (const doc of [
      ...docs,
      raw,
      compacted,
      dependent,
      reordered,
      mergedReordered,
    ])
      doc.destroy()
  }

  console.log(JSON.stringify({ yjs: "13.6.33", results }, null, 2))
})
