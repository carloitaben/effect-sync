import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import { indexedDB } from "fake-indexeddb"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import { inspectPendingEntries } from "../src/replication/JournalReplay.ts"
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

const alice = "alice"
const aliceNamespace = String(BookmarkStore.make(alice))
const bobNamespace = String(BookmarkStore.make("bob"))
beforeAll(installJournalGlobals)

describe("malformed projection progress", () => {
  it.live("explicit rebuild repairs raw malformed progress", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projection = uniqueDatabase("malformed-progress")
        const journal = yield* makeJournal(
          uniqueDatabase("malformed-progress-journal"),
        )
        const owner = yield* makeOwner(projection)
        const materializer = yield* bookmarkMaterializer({
          account: alice,
          owner,
          journal,
        })
        yield* writeLocal(journal, [
          BookmarkRow.set(bookmark("fox", 1)),
          BookmarkRow.set(bookmark("wolf", 2)),
        ])
        yield* materializer.apply
        yield* seedSibling(projection, bobNamespace)
        const remoteId = EventJournal.makeRemoteIdUnsafe()

        const before = {
          entries: yield* journal.entries,
          pending: yield* inspectPendingEntries(journal, remoteId),
          bobRows: yield* inspectRows(projection, bobNamespace),
          bobProgress: yield* inspectProgress(projection, bobNamespace),
          bobMeta: yield* inspectMeta(projection, bobNamespace),
          aliceRevision: (yield* inspectMeta(projection, aliceNamespace))!
            .revision,
        }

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
              const tx = db.transaction("projection-progress", "readwrite")
              tx.objectStore("projection-progress").put({
                namespace: aliceNamespace,
                entryId: 123,
              })
              tx.oncomplete = () => resolve()
              tx.onerror = () => reject(tx.error)
              tx.onabort = () => reject(tx.error)
            }),
        )
        db.close()

        expect((yield* Effect.exit(materializer.apply))._tag).toBe("Failure")
        expect(yield* materializer.rebuild).toMatchObject({
          rebuilt: true,
          appliedEntries: 2,
        })

        const validJournalIds = new Set(
          before.entries.map((entry) => entry.idString),
        )
        const progress = yield* inspectProgress(projection, aliceNamespace)
        expect(progress).toHaveLength(validJournalIds.size)
        expect(progress.every((row) => validJournalIds.has(row.entryId))).toBe(
          true,
        )
        expect(
          (yield* inspectRows(projection, aliceNamespace))
            .map(({ characterId, createdAt }) => [
              characterId,
              createdAt.getTime(),
            ])
            .sort(),
        ).toEqual([
          ["fox", 1],
          ["wolf", 2],
        ])
        expect(yield* journal.entries).toEqual(before.entries)
        expect(yield* inspectPendingEntries(journal, remoteId)).toEqual(
          before.pending,
        )
        expect(yield* inspectRows(projection, bobNamespace)).toEqual(
          before.bobRows,
        )
        expect(yield* inspectProgress(projection, bobNamespace)).toEqual(
          before.bobProgress,
        )
        expect(yield* inspectMeta(projection, bobNamespace)).toEqual(
          before.bobMeta,
        )
        expect(yield* inspectMeta(projection, aliceNamespace)).toMatchObject({
          revision: before.aliceRevision + 1,
        })
      }),
    ),
  )
})
