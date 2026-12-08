import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { type EventLogMessage } from "effect/eventlog"
import * as Fiber from "effect/Fiber"
import { BookmarkProjectionDomain } from "../src/bookmarks/BookmarkMaterializer.ts"
import {
  BookmarkProjectionVersion,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import type { ProjectionDomain } from "../src/replication/projection/ProjectionMaterializer.ts"
import { makeProjectionMaterializer } from "../src/replication/projection/ProjectionMaterializer.ts"
import { ProjectionControls } from "../src/replication/projection/ProjectionSchema.ts"
import {
  bookmark,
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
const storeId: EventLogMessage.StoreId = BookmarkStore.make(account)
const namespace = String(storeId)

beforeAll(installJournalGlobals)

const normalized = (rows: ReadonlyArray<BookmarkProjectionRow>) =>
  [...rows]
    .map((row) => ({
      characterId: row.characterId,
      createdAt: row.createdAt.getTime(),
    }))
    .sort((a, b) => a.characterId.localeCompare(b.characterId))

const sortedProgress = (rows: ReadonlyArray<{ readonly entryId: string }>) =>
  rows.map((row) => row.entryId).sort()

const gatedDomain = (
  entered: Deferred.Deferred<void>,
  release: Deferred.Deferred<void>,
): ProjectionDomain<
  typeof BookmarkProjectionVersion,
  BookmarkProjectionRow
> => {
  let first = true
  return {
    ...BookmarkProjectionDomain,
    prepare: (options) =>
      Effect.gen(function* () {
        if (first) {
          first = false
          yield* Deferred.succeed(entered, undefined)
          yield* Deferred.await(release)
        }
        return yield* BookmarkProjectionDomain.prepare(options)
      }),
  }
}

const twoInstances = (label: string) =>
  Effect.gen(function* () {
    const projectionDatabase = uniqueDatabase(`${label}-projection`)
    const journalDatabase = uniqueDatabase(`${label}-journal`)
    const ownerA = yield* makeOwner(projectionDatabase)
    const ownerB = yield* makeOwner(projectionDatabase)
    const journalA = yield* withFallbackLock(
      yield* makeJournal(journalDatabase),
    )
    const journalB = yield* withFallbackLock(
      yield* makeJournal(journalDatabase),
    )
    const entered = yield* Deferred.make<void>()
    const release = yield* Deferred.make<void>()
    return {
      projectionDatabase,
      ownerA,
      ownerB,
      journalA,
      journalB,
      entered,
      release,
    }
  })

describe("bookmark materializer revision fence", () => {
  it.live("stale apply cannot overwrite a newer peer commit", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const {
          projectionDatabase,
          ownerA,
          ownerB,
          journalA,
          journalB,
          entered,
          release,
        } = yield* twoInstances("stale-apply")
        const a = yield* makeProjectionMaterializer({
          owner: ownerA,
          journal: journalA,
          storeId,
          binding: { parse: BookmarkStore.parse, resourceKey: account },
          controls: ProjectionControls,
          domain: BookmarkProjectionDomain,
        })
        const b = yield* makeProjectionMaterializer({
          owner: ownerB,
          journal: journalB,
          storeId,
          binding: { parse: BookmarkStore.parse, resourceKey: account },
          controls: ProjectionControls,
          domain: gatedDomain(entered, release),
        })

        yield* writeLocal(journalA, [BookmarkRow.set(bookmark("fox", 100))])
        const bFiber = yield* b.apply.pipe(Effect.forkScoped)
        yield* Deferred.await(entered)

        yield* writeLocal(journalA, [BookmarkRow.set(bookmark("fox", 200))])
        const aResult = yield* a.apply
        expect(aResult.revision).toBe(1)

        yield* Deferred.succeed(release, undefined)
        const bResult = yield* Fiber.join(bFiber)
        // B retries against the committed revision and has nothing left.
        expect(bResult).toMatchObject({
          revision: 1,
          appliedEntries: 0,
        })

        expect(
          normalized(yield* inspectRows(projectionDatabase, namespace)),
        ).toEqual([{ characterId: "fox", createdAt: 200 }])
        expect(
          sortedProgress(yield* inspectProgress(projectionDatabase, namespace)),
        ).toEqual(
          (yield* journalA.entries).map((entry) => entry.idString).sort(),
        )
        expect(yield* inspectMeta(projectionDatabase, namespace)).toMatchObject(
          {
            revision: 1,
          },
        )
      }),
    ),
  )

  it.live(
    "stale rebuild loses the revision CAS to a newer apply and retries",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const {
            projectionDatabase,
            ownerA,
            ownerB,
            journalA,
            journalB,
            entered,
            release,
          } = yield* twoInstances("stale-rebuild")
          const a = yield* makeProjectionMaterializer({
            owner: ownerA,
            journal: journalA,
            storeId,
            binding: { parse: BookmarkStore.parse, resourceKey: account },
            controls: ProjectionControls,
            domain: BookmarkProjectionDomain,
          })
          const b = yield* makeProjectionMaterializer({
            owner: ownerB,
            journal: journalB,
            storeId,
            binding: { parse: BookmarkStore.parse, resourceKey: account },
            controls: ProjectionControls,
            domain: gatedDomain(entered, release),
          })

          yield* writeLocal(journalA, [BookmarkRow.set(bookmark("fox", 100))])
          expect((yield* a.apply).revision).toBe(1)

          const bFiber = yield* b.rebuild.pipe(Effect.forkScoped)
          yield* Deferred.await(entered)

          yield* writeLocal(journalA, [BookmarkRow.set(bookmark("fox", 200))])
          expect((yield* a.apply).revision).toBe(2)
          // B's prepared rebuild still expects revision 1, so its first commit
          // loses the CAS; the retry re-derives from the newer journal.

          yield* Deferred.succeed(release, undefined)
          const bResult = yield* Fiber.join(bFiber)
          expect(bResult.rebuilt).toBe(true)
          expect(bResult.revision).toBe(3)

          expect(
            normalized(yield* inspectRows(projectionDatabase, namespace)),
          ).toEqual([{ characterId: "fox", createdAt: 200 }])
          expect(
            sortedProgress(
              yield* inspectProgress(projectionDatabase, namespace),
            ),
          ).toEqual(
            (yield* journalA.entries).map((entry) => entry.idString).sort(),
          )
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toMatchObject({
            revision: 3,
          })
        }),
      ),
  )
})
