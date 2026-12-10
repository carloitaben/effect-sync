import { describe, it } from "@effect/vitest"
import { EventJournal } from "effect/eventlog"
import { makeConflictIndex } from "../src/replication/JournalReplay.ts"

const entry = (msecs: number, event: string, primaryKey: string) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe({ msecs }),
    event,
    primaryKey,
    payload: new Uint8Array(),
  })

const checksum = (rows: ReadonlyArray<EventJournal.Entry>) =>
  rows.reduce((hash, item) => {
    const id = item.idString
    return (
      Math.imul(
        hash ^ id.length ^ id.charCodeAt(0) ^ id.charCodeAt(id.length - 1),
        16777619,
      ) >>> 0
    )
  }, rows.length)

const summarize = (samples: ReadonlyArray<number>) => {
  const sorted = [...samples].sort((a, b) => a - b)
  return {
    medianMs: sorted[Math.floor(sorted.length / 2)],
    rangeMs: [sorted[0], sorted.at(-1)],
  }
}

const measure = (
  entries: ReadonlyArray<EventJournal.Entry>,
  queries: ReadonlyArray<EventJournal.Entry>,
) => {
  const direct = (incoming: EventJournal.Entry) =>
    entries.filter(
      (candidate) =>
        candidate.event === incoming.event &&
        candidate.primaryKey === incoming.primaryKey &&
        EventJournal.Entry.Order(candidate, incoming) > 0,
    )
  const execute = (
    lookup: (incoming: EventJournal.Entry) => ReadonlyArray<EventJournal.Entry>,
  ) => {
    let total = 0
    for (const query of queries) total += checksum(lookup(query))
    return total
  }
  const expected = execute(direct)
  const indexedRun = () => {
    const start = performance.now()
    const lookup = makeConflictIndex(entries)
    const buildMs = performance.now() - start
    const result = execute(lookup)
    const totalMs = performance.now() - start
    if (result !== expected)
      throw new Error("conflict benchmark output changed")
    return { buildMs, totalMs, result }
  }
  if (indexedRun().result !== expected)
    throw new Error("conflict benchmark output mismatch")
  const run = (lookup: typeof direct) => {
    const start = performance.now()
    const result = execute(lookup)
    if (result !== expected)
      throw new Error("conflict benchmark output changed")
    return performance.now() - start
  }
  for (let i = 0; i < 2; i++) {
    run(direct)
    indexedRun()
  }
  const old: number[] = []
  const fast: number[] = []
  const builds: number[] = []
  for (let i = 0; i < 7; i++) {
    old.push(run(direct))
    const sample = indexedRun()
    fast.push(sample.totalMs)
    builds.push(sample.buildMs)
  }
  const actualCandidates = queries.reduce(
    (sum, q) =>
      sum +
      entries.filter(
        (e) => e.event === q.event && e.primaryKey === q.primaryKey,
      ).length,
    0,
  )
  return {
    queries: queries.length,
    matchingBucketCandidates: actualCandidates,
    checksum: expected,
    filterTotal: summarize(old),
    indexedTotalIncludingBuild: summarize(fast),
    indexBuild: summarize(builds),
  }
}

const runSize = (size: number) => {
  const entries = {
    uniqueKeys: Array.from({ length: size }, (_, i) =>
      entry(10_000 + i, "bookmark:set", `key-${i}`),
    ),
    mixed: Array.from({ length: size }, (_, i) =>
      entry(10_000 + i, `event-${i % 8}`, `key-${i % 64}`),
    ),
    hot: Array.from({ length: size }, (_, i) =>
      entry(10_000 + i, "bookmark:set", "same-key"),
    ),
  }
  return Object.entries(entries).flatMap(([workload, snapshot]) =>
    [1, 100].map((queryCount) => {
      const queries = Array.from({ length: queryCount }, (_, i) =>
        workload === "uniqueKeys"
          ? entry(1_000 - (i % 100), "bookmark:set", `key-${(i * 97) % size}`)
          : workload === "mixed"
            ? entry(1_000 - (i % 100), `event-${i % 8}`, `key-${i % 64}`)
            : entry(1_000 - (i % 100), "bookmark:set", "same-key"),
      )
      return { size, workload, ...measure(snapshot, queries) }
    }),
  )
}

describe("conflict index benchmark", () => {
  it("emits comparable measurements as structured JSON", ({ skip }) => {
    if (process.env.RUN_CONFLICT_BENCH !== "1") return skip()
    console.log(
      JSON.stringify({
        kind: "conflict-index-benchmark",
        seed: "deterministic-formula-v1",
        runtime: process.version,
        results: [100, 1_000, 10_000, 100_000].flatMap(runSize),
      }),
    )
  }, 120_000)
})
