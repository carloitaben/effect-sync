import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { IDBObjectStore } from "fake-indexeddb"
import { BookmarkProjection } from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import {
  bookmark,
  bookmarkMaterializer,
  inspectMeta,
  inspectProgress,
  inspectRows,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  seedSibling,
  uniqueDatabase,
  writeLocal,
} from "./bookmark-materializer-harness.ts"

const account = "alice"
const namespace = String(BookmarkStore.make(account))
beforeAll(installJournalGlobals)

const failFinalMetaPut = (targetNamespace: string) => {
  const original = IDBObjectStore.prototype.put
  let rowPut = false
  let progressPut = false
  let injected = false
  IDBObjectStore.prototype.put = function (value, ...args) {
    if (
      this.name === "bookmark-resource" &&
      (value as { namespace?: string }).namespace === targetNamespace
    )
      rowPut = true
    if (
      this.name === "projection-progress" &&
      (value as { namespace?: string }).namespace === targetNamespace
    )
      progressPut = true
    if (
      this.name === "projection-meta" &&
      (value as { namespace?: string }).namespace === targetNamespace &&
      rowPut &&
      progressPut
    ) {
      injected = true
      throw new DOMException(
        "Injected final metadata write failure",
        "QuotaExceededError",
      )
    }
    return original.call(this, value, ...args)
  }
  return {
    injected: () => injected,
    restore: () => {
      IDBObjectStore.prototype.put = original
    },
  }
}

describe("projection commit boundary", () => {
  it.live(
    "aborts initial row and progress writes when final meta put fails",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("commit-initial")
          const journal = yield* makeJournal(
            uniqueDatabase("commit-initial-journal"),
          )
          const owner = yield* makeOwner(projection)
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
          const entriesBefore = (yield* journal.entries).map(
            (entry) => entry.idString,
          )
          const inject = failFinalMetaPut(namespace)
          let exit
          try {
            const materializer = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
            })
            exit = yield* Effect.exit(materializer.apply)
          } finally {
            inject.restore()
          }
          expect(inject.injected()).toBe(true)
          expect(exit?._tag).toBe("Failure")
          expect(yield* inspectRows(projection, namespace)).toEqual([])
          expect(yield* inspectProgress(projection, namespace)).toEqual([])
          expect(yield* inspectMeta(projection, namespace)).toBeUndefined()
          expect(
            (yield* journal.entries).map((entry) => entry.idString),
          ).toEqual(entriesBefore)
        }),
      ),
  )

  it.live(
    "preserves a committed version across failed upgrade, then reopens and retries",
    () =>
      Effect.gen(function* () {
        const projection = uniqueDatabase("commit-upgrade")
        const journalDatabase = uniqueDatabase("commit-upgrade-journal")
        const journalIds: Array<string> = []
        yield* seedSibling(projection, "sibling")
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeOwner(projection)
            const journal = yield* makeJournal(journalDatabase)
            yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
            journalIds.push(
              ...(yield* journal.entries).map((entry) => entry.idString),
            )
            const original = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
            })
            yield* original.apply
            const rowsBefore = yield* inspectRows(projection, namespace)
            const progressBefore = yield* inspectProgress(projection, namespace)
            const metaBefore = yield* inspectMeta(projection, namespace)
            const upgraded = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
              domain: { ...BookmarkProjection, schemaVersion: 2 },
            })
            const inject = failFinalMetaPut(namespace)
            let exit
            try {
              exit = yield* Effect.exit(upgraded.apply)
            } finally {
              inject.restore()
            }
            expect(inject.injected()).toBe(true)
            expect(exit?._tag).toBe("Failure")
            expect(yield* inspectRows(projection, namespace)).toEqual(
              rowsBefore,
            )
            expect(yield* inspectProgress(projection, namespace)).toEqual(
              progressBefore,
            )
            expect(yield* inspectMeta(projection, namespace)).toEqual(
              metaBefore,
            )
            expect(yield* inspectRows(projection, "sibling")).toHaveLength(1)
            expect(
              (yield* journal.entries).map((entry) => entry.idString),
            ).toEqual(journalIds)
          }),
        )
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeOwner(projection)
            const journal = yield* makeJournal(journalDatabase)
            const retry = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
              domain: { ...BookmarkProjection, schemaVersion: 2 },
            })
            expect(yield* retry.apply).toMatchObject({
              rebuilt: true,
              appliedEntries: 1,
            })
            expect(
              (yield* inspectRows(projection, namespace)).map(
                (row) => row.characterId,
              ),
            ).toEqual(["fox"])
            expect(yield* inspectMeta(projection, namespace)).toMatchObject({
              schemaVersion: 2,
              revision: 2,
            })
            expect(yield* inspectRows(projection, "sibling")).toHaveLength(1)
          }),
        )
      }),
  )
})
