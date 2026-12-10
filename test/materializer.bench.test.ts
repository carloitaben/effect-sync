import { describe, it } from "@effect/vitest"
import { beforeAll } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import { BookmarkProjection } from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow } from "../src/bookmarks/Bookmarks.ts"
import {
  bookmark,
  bookmarkMaterializer,
  importRemote,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  remoteEntry,
  uniqueDatabase,
  writeLocal,
} from "./bookmark-materializer-harness.ts"

beforeAll(installJournalGlobals)

describe("native materializer benchmark", () => {
  it.live("reports opt-in fake IndexedDB samples", ({ skip }) => {
    if (process.env.RUN_MATERIALIZER_BENCH !== "1") return skip()
    const sizes = [100, 1_000, 10_000]
    return Effect.gen(function* () {
      const results = []
      for (const size of sizes) {
        const journal = yield* makeJournal(
          uniqueDatabase(`mat-journal-${size}`),
        )
        const owner = yield* makeOwner(uniqueDatabase(`mat-projection-${size}`))
        const counters = {
          entriesReads: 0,
          entriesRead: 0,
          prepareCalls: 0,
          conflictEntriesConsumed: 0,
        }
        const measuredJournal = EventJournal.EventJournal.of({
          ...journal,
          entries: journal.entries.pipe(
            Effect.tap((entries) =>
              Effect.sync(() => {
                counters.entriesReads++
                counters.entriesRead += entries.length
              }),
            ),
          ),
        })
        const domain = {
          ...BookmarkProjection,
          prepare: (
            options: Parameters<typeof BookmarkProjection.prepare>[0],
          ) => {
            counters.prepareCalls++
            counters.conflictEntriesConsumed += options.conflicts.length
            return BookmarkProjection.prepare(options)
          },
        }
        const materializer = yield* bookmarkMaterializer({
          account: `bench-${size}`,
          owner,
          journal: measuredJournal,
          domain,
        })
        const writes = Array.from({ length: size }, (_, i) =>
          BookmarkRow.set(bookmark(`character-${i}`, i)),
        )
        const seedStart = performance.now()
        yield* writeLocal(
          journal,
          writes as [
            (typeof writes)[number],
            ...Array<(typeof writes)[number]>,
          ],
        )
        const seedMs = performance.now() - seedStart
        const coldMemoryBefore = process.memoryUsage()
        const startCold = performance.now()
        yield* materializer.apply
        const coldMs = performance.now() - startCold
        const coldMemoryAfter = process.memoryUsage()
        const coldCounts = { ...counters }
        Object.assign(counters, {
          entriesReads: 0,
          entriesRead: 0,
          prepareCalls: 0,
          conflictEntriesConsumed: 0,
        })
        const startWarm = performance.now()
        yield* materializer.apply
        const warmMs = performance.now() - startWarm
        const warmCounts = { ...counters }
        Object.assign(counters, {
          entriesReads: 0,
          entriesRead: 0,
          prepareCalls: 0,
          conflictEntriesConsumed: 0,
        })
        const singleStart = performance.now()
        yield* writeLocal(journal, [
          BookmarkRow.set(bookmark(`new-${size}`, size + 1)),
        ])
        yield* materializer.apply
        const singleAppendMs = performance.now() - singleStart
        const remoteCatchup = []
        const remoteCount = Math.min(size, 256)
        for (const chunkSize of [16, 64, 256, remoteCount]) {
          const remote = Array.from({ length: remoteCount }, (_, i) =>
            remoteEntry(
              100_000 + chunkSize * 1_000 + i,
              i,
              BookmarkRow.set(bookmark(`remote-${size}-${chunkSize}-${i}`, i)),
            ),
          )
          const start = performance.now()
          let successfulNonemptyCommits = 0
          const beforeMemory = process.memoryUsage()
          Object.assign(counters, {
            entriesReads: 0,
            entriesRead: 0,
            prepareCalls: 0,
            conflictEntriesConsumed: 0,
          })
          for (let offset = 0; offset < remote.length; offset += chunkSize) {
            const chunk = remote.slice(offset, offset + chunkSize)
            yield* importRemote(
              journal,
              EventJournal.makeRemoteIdUnsafe(),
              chunk,
            )
            const applied = yield* materializer.apply
            if (applied.appliedEntries > 0) successfulNonemptyCommits++
          }
          remoteCatchup.push({
            chunkSize,
            elapsedMs: performance.now() - start,
            successfulNonemptyCommits,
            notifications:
              "inferred from successful nonempty commit; not independently observed",
            entries: remote.length,
            counters: { ...counters },
            memory: {
              before: beforeMemory,
              after: process.memoryUsage(),
              note: "process-wide point-in-time; GC noise; not peak/per-operation/browser heap",
            },
          })
        }
        const rebuildStart = performance.now()
        yield* materializer.rebuild
        const rebuildMs = performance.now() - rebuildStart
        results.push({
          size,
          seedMs,
          coldMs,
          coldCounts,
          coldMemory: {
            before: coldMemoryBefore,
            after: coldMemoryAfter,
            note: "process-wide point-in-time; GC noise; not peak/per-operation/browser heap",
          },
          warmMs,
          warmCounts,
          singleAppendMs,
          remoteCatchup,
          rebuildMs,
          remoteEntries: remoteCount,
        })
      }
      console.log(
        JSON.stringify({
          kind: "materializer-benchmark",
          runtime: process.version,
          backend: "fake-indexeddb/native-query-builder",
          results,
        }),
      )
    })
  })
})
