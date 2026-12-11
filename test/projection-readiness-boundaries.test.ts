import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import * as Fiber from "effect/Fiber"
import * as Ref from "effect/Ref"
import * as Stream from "effect/Stream"
import { IDBObjectStore } from "fake-indexeddb"
import {
  BookmarkProjection,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import {
  ProjectionError,
  type ProjectionDomain,
} from "../src/replication/projection/ProjectionMaterializer.ts"
import {
  bookmark,
  bookmarkMaterializer,
  inspectMeta,
  inspectProgress,
  inspectRows,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  uniqueDatabase,
  writeLocal,
} from "./bookmark-materializer-harness.ts"

const account = "alice"
const namespace = String(BookmarkStore.make(account))
beforeAll(installJournalGlobals)

const failingPrepare = (): ProjectionDomain<
  typeof import("../src/bookmarks/BookmarkProjection.ts").BookmarkProjectionVersion,
  BookmarkProjectionRow
> => ({
  ...BookmarkProjection,
  prepare: () =>
    Effect.fail(
      new ProjectionError({
        operation: "prepare",
        cause: new Error("injected preparation failure"),
      }),
    ),
})

describe("projection readiness boundaries", () => {
  it.live(
    "revalidates a persisted read after a peer initializes the projection",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("peer-initializes")
          const journal = yield* makeJournal(
            uniqueDatabase("peer-initializes-journal"),
          )
          const ownerA = yield* makeOwner(projection)
          const ownerB = yield* makeOwner(projection)
          const reader = yield* bookmarkMaterializer({
            account,
            owner: ownerA,
            journal,
          })
          const initializer = yield* bookmarkMaterializer({
            account,
            owner: ownerB,
            journal,
          })
          expect((yield* Effect.exit(reader.all))._tag).toBe("Failure")
          yield* initializer.apply
          expect(yield* reader.all).toEqual([])
        }),
      ),
  )

  it.live(
    "refuses replaced history until an explicit rebuild uses current history",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("replaced-history")
          const owner = yield* makeOwner(projection)
          const oldJournal = yield* makeJournal(uniqueDatabase("old-history"))
          const currentJournal = yield* makeJournal(
            uniqueDatabase("new-history"),
          )
          yield* writeLocal(oldJournal, [BookmarkRow.set(bookmark("old", 1))])
          yield* (yield* bookmarkMaterializer({
            account,
            owner,
            journal: oldJournal,
          })).apply
          yield* writeLocal(currentJournal, [
            BookmarkRow.set(bookmark("current", 2)),
          ])
          const upgraded = yield* bookmarkMaterializer({
            account,
            owner,
            journal: currentJournal,
            domain: { ...BookmarkProjection, schemaVersion: 2 },
          })
          const before = {
            rows: yield* inspectRows(projection, namespace),
            progress: yield* inspectProgress(projection, namespace),
            meta: yield* inspectMeta(projection, namespace),
            history: (yield* currentJournal.entries).map(
              (entry) => entry.idString,
            ),
          }
          const failed = yield* Effect.exit(upgraded.apply)
          expect(failed._tag).toBe("Failure")
          expect(String(failed)).toContain("progress-unknown")
          expect(yield* inspectRows(projection, namespace)).toEqual(before.rows)
          expect(yield* inspectProgress(projection, namespace)).toEqual(
            before.progress,
          )
          expect(yield* inspectMeta(projection, namespace)).toEqual(before.meta)
          expect(
            (yield* currentJournal.entries).map((entry) => entry.idString),
          ).toEqual(before.history)
          expect(yield* upgraded.rebuild).toMatchObject({
            rebuilt: true,
            appliedEntries: 1,
          })
          expect((yield* upgraded.all).map((row) => row.characterId)).toEqual([
            "current",
          ])
        }),
      ),
  )

  it.live(
    "fresh journal-read and preparation failures leave no meta and retry cleanly",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          for (const fail of ["journal", "prepare"] as const) {
            const projection = uniqueDatabase(`fresh-${fail}`)
            const owner = yield* makeOwner(projection)
            const journal = yield* makeJournal(
              uniqueDatabase(`fresh-${fail}-journal`),
            )
            yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
            const brokenJournal = {
              ...journal,
              get entries() {
                return Effect.fail(
                  new Error("injected journal read failure"),
                ) as unknown as typeof journal.entries
              },
            } as typeof journal
            const materializer = yield* bookmarkMaterializer({
              account,
              owner,
              journal: fail === "journal" ? brokenJournal : journal,
              ...(fail === "prepare" ? { domain: failingPrepare() } : {}),
            })
            expect((yield* Effect.exit(materializer.apply))._tag).toBe(
              "Failure",
            )
            expect(yield* inspectMeta(projection, namespace)).toBeUndefined()
            expect((yield* Effect.exit(materializer.all))._tag).toBe("Failure")
            expect((yield* Effect.exit(materializer.get("fox")))._tag).toBe(
              "Failure",
            )
            const retry = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
            })
            yield* retry.apply
            expect((yield* retry.all).map((row) => row.characterId)).toEqual([
              "fox",
            ])
          }
        }),
      ),
  )

  it.live(
    "failed empty metadata commit publishes nothing; successful initialization publishes once",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("empty-meta-fault")
          const owner = yield* makeOwner(projection)
          const journal = yield* makeJournal(
            uniqueDatabase("empty-meta-journal"),
          )
          const materializer = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
          })
          const notifications = yield* Ref.make(0)
          const observed = yield* Deferred.make<void>()
          yield* materializer.changes.pipe(
            Stream.runForEach(() =>
              Effect.gen(function* () {
                yield* Ref.update(notifications, (n) => n + 1)
                yield* Deferred.succeed(observed, undefined)
              }),
            ),
            Effect.forkScoped,
          )
          const original = IDBObjectStore.prototype.put
          let injected = false
          IDBObjectStore.prototype.put = function (value, ...args) {
            if (
              this.name === "projection-meta" &&
              (value as { namespace?: string }).namespace === namespace
            ) {
              injected = true
              throw new DOMException(
                "Injected metadata failure",
                "QuotaExceededError",
              )
            }
            return original.call(this, value, ...args)
          }
          let failure
          try {
            failure = yield* Effect.exit(materializer.apply)
          } finally {
            IDBObjectStore.prototype.put = original
          }
          expect(injected).toBe(true)
          expect(failure._tag).toBe("Failure")
          expect(yield* inspectMeta(projection, namespace)).toBeUndefined()
          expect(yield* Ref.get(notifications)).toBe(0)
          expect((yield* Effect.exit(materializer.all))._tag).toBe("Failure")
          expect(yield* materializer.apply).toMatchObject({
            revision: 1,
            appliedEntries: 0,
          })
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
          yield* materializer.apply
          yield* Deferred.await(observed)
          expect(yield* Ref.get(notifications)).toBe(2)
          expect(yield* inspectMeta(projection, namespace)).toMatchObject({
            revision: 2,
          })
          yield* materializer.apply
          expect(yield* Ref.get(notifications)).toBe(2)
          expect(yield* inspectMeta(projection, namespace)).toMatchObject({
            revision: 2,
          })
        }),
      ),
  )

  it.live(
    "interruption before first metadata commit leaves persisted reads unready until reopened apply",
    () =>
      Effect.gen(function* () {
        const projection = uniqueDatabase("initial-interruption")
        const journalDatabase = uniqueDatabase("initial-interruption-journal")
        const entered = yield* Deferred.make<void>()
        const hold = yield* Deferred.make<void>()
        yield* writeLocal(yield* makeJournal(journalDatabase), [
          BookmarkRow.set(bookmark("fox", 1)),
        ])
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeOwner(projection)
            const journal = yield* makeJournal(journalDatabase)
            const gated: ProjectionDomain<
              typeof import("../src/bookmarks/BookmarkProjection.ts").BookmarkProjectionVersion,
              BookmarkProjectionRow
            > = {
              ...BookmarkProjection,
              prepare: (input) =>
                Effect.gen(function* () {
                  yield* Deferred.succeed(entered, undefined)
                  yield* Deferred.await(hold)
                  return yield* BookmarkProjection.prepare(input)
                }),
            }
            const materializer = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
              domain: gated,
            })
            const fiber = yield* materializer.apply.pipe(Effect.forkScoped)
            yield* Deferred.await(entered)
            yield* Fiber.interrupt(fiber)
            expect(yield* inspectMeta(projection, namespace)).toBeUndefined()
            expect(yield* inspectRows(projection, namespace)).toEqual([])
            expect(yield* inspectProgress(projection, namespace)).toEqual([])
            expect((yield* Effect.exit(materializer.all))._tag).toBe("Failure")
            expect(yield* journal.entries).toHaveLength(1)
          }),
        )
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeOwner(projection)
            const journal = yield* makeJournal(journalDatabase)
            const reopened = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
            })
            expect((yield* Effect.exit(reopened.get("fox")))._tag).toBe(
              "Failure",
            )
            yield* reopened.apply
            expect((yield* reopened.all).map((row) => row.characterId)).toEqual(
              ["fox"],
            )
            expect(yield* journal.entries).toHaveLength(1)
          }),
        )
      }),
  )
})
