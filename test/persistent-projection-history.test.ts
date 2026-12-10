import { describe, expect, it, beforeAll } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as fc from "fast-check"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import {
  bookmark,
  bookmarkMaterializer,
  coldReplay,
  importRemote,
  inspectRows,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  remoteEntry,
  uniqueDatabase,
} from "./bookmark-materializer-harness.ts"

type Operation =
  | { readonly _tag: "set"; readonly key: string; readonly time: number }
  | { readonly _tag: "patch"; readonly key: string; readonly time: number }
  | { readonly _tag: "remove"; readonly key: string }

const operation: fc.Arbitrary<Operation> = fc.oneof(
  fc.record({
    _tag: fc.constant("set" as const),
    key: fc.constantFrom("a", "b", "c"),
    time: fc.integer({ min: 0, max: 10_000 }),
  }),
  fc.record({
    _tag: fc.constant("patch" as const),
    key: fc.constantFrom("a", "b", "c"),
    time: fc.integer({ min: 0, max: 10_000 }),
  }),
  fc.record({
    _tag: fc.constant("remove" as const),
    key: fc.constantFrom("a", "b", "c"),
  }),
)

const account = "property-account"
const namespace = String(BookmarkStore.make(account))

const normalize = (
  rows: ReadonlyArray<{
    readonly characterId: string
    readonly createdAt: Date
  }>,
) =>
  [...rows]
    .map(({ characterId, createdAt }) => ({
      characterId,
      time: createdAt.getTime(),
    }))
    .sort((a, b) => a.characterId.localeCompare(b.characterId))

beforeAll(installJournalGlobals)

describe("journal conflict index projection parity", () => {
  it.live(
    "matches a clean native EventRow replay after bounded remote journal histories",
    () =>
      Effect.promise(() =>
        fc.assert(
          fc.asyncProperty(
            fc.array(operation, { minLength: 1, maxLength: 24 }),
            (operations) =>
              Effect.runPromise(
                Effect.gen(function* () {
                  const projectionDb = uniqueDatabase("history-projection")
                  const journalDb = uniqueDatabase("history-journal")
                  const expected = yield* Effect.scoped(
                    Effect.gen(function* () {
                      const owner = yield* makeOwner(projectionDb)
                      const journal = yield* makeJournal(journalDb)
                      const materializer = yield* bookmarkMaterializer({
                        account,
                        owner,
                        journal,
                      })
                      const remoteId = EventJournal.makeRemoteIdUnsafe()

                      // Descending entry times deliberately deliver older IDs last.
                      for (const [index, op] of operations.entries()) {
                        const write =
                          op._tag === "set"
                            ? BookmarkRow.set(bookmark(op.key, op.time))
                            : op._tag === "patch"
                              ? BookmarkRow.patch(op.key, {
                                  createdAt: new Date(op.time),
                                })
                              : BookmarkRow.remove(op.key)
                        yield* importRemote(journal, remoteId, [
                          remoteEntry(20_000 - index, index, write),
                        ])
                        if (index % 3 !== 1) yield* materializer.apply
                        if (index % 4 === 0) yield* materializer.apply
                      }

                      // A missed notification is represented by accepted journal
                      // writes left unapplied until this explicit scan.
                      yield* materializer.apply
                      const oracle = yield* coldReplay(
                        journal,
                        BookmarkStore.make(account),
                      )
                      const expectedRows = normalize([...oracle.values()])
                      expect(
                        normalize(yield* inspectRows(projectionDb, namespace)),
                      ).toEqual(expectedRows)

                      yield* materializer.rebuild
                      expect(
                        normalize(yield* inspectRows(projectionDb, namespace)),
                      ).toEqual(expectedRows)
                      return expectedRows
                    }),
                  )

                  // The first scope has closed. Reopen both durable databases.
                  yield* Effect.scoped(
                    Effect.gen(function* () {
                      const owner = yield* makeOwner(projectionDb)
                      const journal = yield* makeJournal(journalDb)
                      const materializer = yield* bookmarkMaterializer({
                        account,
                        owner,
                        journal,
                      })
                      const actual = (yield* inspectRows(
                        projectionDb,
                        namespace,
                      ))
                        .map(({ characterId, createdAt }) => ({
                          characterId,
                          time: createdAt.getTime(),
                        }))
                        .sort((a, b) =>
                          a.characterId.localeCompare(b.characterId),
                        )
                      expect(actual).toEqual(expected)
                      expect((yield* materializer.apply).appliedEntries).toBe(0)
                    }),
                  )
                }),
              ),
          ),
          { numRuns: 30, seed: 20261210 },
        ),
      ),
    120_000,
  )
})
