import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import * as Fiber from "effect/Fiber"
import { indexedDB } from "fake-indexeddb"
import {
  BookmarkProjection,
  BookmarkProjectionVersion,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import type { ProjectionDomain } from "../src/replication/projection/ProjectionMaterializer.ts"
import {
  bookmark,
  bookmarkMaterializer,
  coldReplay,
  deleteMeta,
  inspectMeta,
  inspectProgress,
  inspectRows,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  uniqueDatabase,
  withFallbackLock,
  writeLocal,
} from "./bookmark-materializer-harness.ts"

const account = "alice"
const namespace = String(BookmarkStore.make(account))
beforeAll(installJournalGlobals)

const normalized = (
  rows: ReadonlyArray<{
    readonly characterId: string
    readonly createdAt: Date
  }>,
) =>
  [...rows]
    .map(({ characterId, createdAt }) => ({
      characterId,
      createdAt: createdAt.getTime(),
    }))
    .sort((a, b) => a.characterId.localeCompare(b.characterId))

const gated = (
  entered: Deferred.Deferred<void>,
  release: Deferred.Deferred<void>,
): ProjectionDomain<
  typeof BookmarkProjectionVersion,
  BookmarkProjectionRow
> => ({
  ...BookmarkProjection,
  prepare: (input) =>
    Effect.gen(function* () {
      yield* Deferred.succeed(entered, undefined)
      yield* Deferred.await(release)
      return yield* BookmarkProjection.prepare(input)
    }),
})

describe("projection recovery races", () => {
  it.live(
    "explicit rebuild clears malformed orphan rows without decoding them",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("malformed-orphan-projection")
          const journal = yield* makeJournal(
            uniqueDatabase("malformed-orphan-journal"),
          )
          const owner = yield* makeOwner(projection)
          const materializer = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
          })
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
          yield* materializer.apply
          yield* deleteMeta(projection, namespace)
          const db = yield* Effect.promise(
            () =>
              new Promise<IDBDatabase>((resolve, reject) => {
                const request = indexedDB.open(projection)
                request.onsuccess = () => resolve(request.result)
                request.onerror = () => reject(request.error)
              }),
          )
          yield* Effect.promise(
            () =>
              new Promise<void>((resolve, reject) => {
                const tx = db.transaction("bookmark-resource", "readwrite")
                tx.objectStore("bookmark-resource").put({
                  namespace,
                  characterId: "broken",
                  createdAt: "not-a-date",
                })
                tx.oncomplete = () => resolve()
                tx.onerror = () => reject(tx.error)
              }),
          )
          db.close()
          expect((yield* Effect.exit(materializer.all))._tag).toBe("Failure")
          const result = yield* materializer.rebuild
          expect(result.rebuilt).toBe(true)
          expect(normalized(yield* inspectRows(projection, namespace))).toEqual(
            normalized(
              [
                ...(yield* coldReplay(journal, BookmarkStore.make(account))),
              ].map(([characterId, row]) => ({
                characterId,
                createdAt: row.createdAt,
              })),
            ),
          )
          expect(yield* inspectProgress(projection, namespace)).toHaveLength(1)
          expect(yield* inspectMeta(projection, namespace)).toMatchObject({
            revision: 2,
          })
          expect(yield* journal.entries).toHaveLength(1)
        }),
      ),
  )

  it.live(
    "a stale explicit rebuild cannot overwrite an automatic newer schema upgrade",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("recovery-race-projection")
          const journalDb = uniqueDatabase("recovery-race-journal")
          const ownerA = yield* makeOwner(projection)
          const ownerB = yield* makeOwner(projection)
          const journalA = yield* withFallbackLock(
            yield* makeJournal(journalDb),
          )
          const journalB = yield* withFallbackLock(
            yield* makeJournal(journalDb),
          )
          const entered = yield* Deferred.make<void>()
          const release = yield* Deferred.make<void>()
          yield* writeLocal(journalA, [BookmarkRow.set(bookmark("fox", 1))])
          const v1 = yield* bookmarkMaterializer({
            account,
            owner: ownerA,
            journal: journalA,
          })
          yield* v1.apply
          const beforeRows = yield* inspectRows(projection, namespace)
          const beforeProgress = yield* inspectProgress(projection, namespace)
          const stale = yield* bookmarkMaterializer({
            account,
            owner: ownerA,
            journal: journalA,
            domain: gated(entered, release),
          })
          const rebuild = yield* stale.rebuild.pipe(Effect.forkScoped)
          yield* Deferred.await(entered)
          yield* writeLocal(journalA, [BookmarkRow.set(bookmark("wolf", 2))])
          const v2 = yield* bookmarkMaterializer({
            account,
            owner: ownerB,
            journal: journalB,
            domain: { ...BookmarkProjection, schemaVersion: 2 },
          })
          expect(yield* v2.apply).toMatchObject({ rebuilt: true, revision: 2 })
          const upgradedRows = yield* inspectRows(projection, namespace)
          const upgradedProgress = yield* inspectProgress(projection, namespace)
          const upgradedMeta = yield* inspectMeta(projection, namespace)
          yield* Deferred.succeed(release, undefined)
          const exit = yield* Fiber.await(rebuild)
          expect(exit._tag).toBe("Failure")
          expect(upgradedRows).not.toEqual(beforeRows)
          expect(upgradedProgress).toHaveLength(beforeProgress.length + 1)
          expect(yield* inspectRows(projection, namespace)).toEqual(
            upgradedRows,
          )
          expect(yield* inspectProgress(projection, namespace)).toEqual(
            upgradedProgress,
          )
          expect(yield* inspectMeta(projection, namespace)).toEqual(
            upgradedMeta,
          )
          expect(upgradedMeta).toMatchObject({ schemaVersion: 2, revision: 2 })
        }),
      ),
  )

  it.live("lower-to-higher automatic apply reads the journal once", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projection = uniqueDatabase("journal-once-projection")
        const journal = yield* makeJournal(
          uniqueDatabase("journal-once-journal"),
        )
        const owner = yield* makeOwner(projection)
        yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
        yield* (yield* bookmarkMaterializer({ account, owner, journal })).apply
        yield* writeLocal(journal, [BookmarkRow.set(bookmark("wolf", 2))])
        let reads = 0
        const counted = {
          ...journal,
          get entries() {
            reads++
            return journal.entries
          },
        }
        const materializer = yield* bookmarkMaterializer({
          account,
          owner,
          journal: counted,
          domain: { ...BookmarkProjection, schemaVersion: 2 },
        })
        expect(yield* materializer.apply).toMatchObject({
          rebuilt: true,
          appliedEntries: 2,
        })
        expect(reads).toBe(1)
        expect(normalized(yield* inspectRows(projection, namespace))).toEqual([
          { characterId: "fox", createdAt: 1 },
          { characterId: "wolf", createdAt: 2 },
        ])
      }),
    ),
  )
})
