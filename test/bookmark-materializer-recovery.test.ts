import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventLogMessage } from "effect/eventlog"
import * as Fiber from "effect/Fiber"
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
  coldReplay,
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
const storeId: EventLogMessage.StoreId = BookmarkStore.make(account)
const namespace = String(storeId)

beforeAll(installJournalGlobals)

const failPrepare = (): ProjectionDomain<
  typeof import("../src/bookmarks/BookmarkProjection.ts").BookmarkProjectionVersion,
  BookmarkProjectionRow
> => ({
  ...BookmarkProjection,
  prepare: () =>
    Effect.fail(
      new ProjectionError({
        operation: "prepare",
        cause: new Error("interrupted preparation"),
      }),
    ),
})

describe("bookmark projection recovery", () => {
  it.live(
    "interrupts semantic preparation, closes owners, then reopens and retries",
    () =>
      Effect.gen(function* () {
        const projectionDatabase = uniqueDatabase("semantic-retry-projection")
        const journalDatabase = uniqueDatabase("semantic-retry-journal")
        const ready = yield* Deferred.make<void>()
        const hold = yield* Deferred.make<void>()

        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeOwner(projectionDatabase)
            const journal = yield* makeJournal(journalDatabase)
            yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 100))])
            const original = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
            })
            yield* original.apply

            const upgrading = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
              domain: {
                ...BookmarkProjection,
                schemaVersion: 2,
                prepare: (input) =>
                  Effect.gen(function* () {
                    yield* Deferred.succeed(ready, undefined)
                    yield* Deferred.await(hold)
                    return yield* BookmarkProjection.prepare(input)
                  }),
              },
            })
            const fiber = yield* upgrading.apply.pipe(Effect.forkScoped)
            yield* Deferred.await(ready)
            yield* Fiber.interrupt(fiber)
            expect(
              yield* inspectMeta(projectionDatabase, namespace),
            ).toMatchObject({
              schemaVersion: 1,
              revision: 1,
            })
          }),
        )

        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeOwner(projectionDatabase)
            const journal = yield* makeJournal(journalDatabase)
            const upgraded = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
              domain: { ...BookmarkProjection, schemaVersion: 2 },
            })
            expect(yield* upgraded.apply).toMatchObject({
              rebuilt: true,
              appliedEntries: 1,
            })
            expect(
              yield* inspectMeta(projectionDatabase, namespace),
            ).toMatchObject({
              schemaVersion: 2,
              revision: 2,
            })
            expect((yield* upgraded.all).map((row) => row.characterId)).toEqual(
              ["fox"],
            )
          }),
        )
      }),
  )

  it.live(
    "failed initial preparation leaves no completion; replay matches cold replay",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projectionDatabase = uniqueDatabase(
            "prepare-failure-projection",
          )
          const journalDatabase = uniqueDatabase("prepare-failure-journal")
          const owner = yield* makeOwner(projectionDatabase)
          const journal = yield* makeJournal(journalDatabase)
          yield* writeLocal(journal, [
            BookmarkRow.set(bookmark("fox", 100)),
            BookmarkRow.set(bookmark("wolf", 200)),
          ])
          const failed = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
            domain: failPrepare(),
          })
          const exit = yield* Effect.exit(failed.apply)
          expect(exit._tag).toBe("Failure")
          expect(yield* inspectRows(projectionDatabase, namespace)).toEqual([])
          expect(yield* inspectProgress(projectionDatabase, namespace)).toEqual(
            [],
          )
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toBeUndefined()

          const reopened = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
          })
          yield* reopened.apply
          const replay = yield* coldReplay(journal, storeId)
          expect(
            (yield* inspectRows(projectionDatabase, namespace))
              .map(({ characterId, createdAt }) => ({
                characterId,
                createdAt: createdAt.getTime(),
              }))
              .sort((a, b) => a.characterId.localeCompare(b.characterId)),
          ).toEqual(
            [...replay]
              .map(([characterId, row]) => ({
                characterId,
                createdAt: row.createdAt.getTime(),
              }))
              .sort((a, b) => a.characterId.localeCompare(b.characterId)),
          )
          expect(
            yield* inspectProgress(projectionDatabase, namespace),
          ).toHaveLength(2)
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toMatchObject({
            revision: 1,
          })
        }),
      ),
  )

  it.live(
    "failed rebuild preparation preserves committed rows, progress, and meta",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projectionDatabase = uniqueDatabase(
            "rebuild-prepare-failure-projection",
          )
          const journal = yield* makeJournal(
            uniqueDatabase("rebuild-prepare-failure-journal"),
          )
          const owner = yield* makeOwner(projectionDatabase)
          const healthy = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
          })
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 100))])
          yield* healthy.apply
          const rowsBefore = yield* inspectRows(projectionDatabase, namespace)
          const progressBefore = yield* inspectProgress(
            projectionDatabase,
            namespace,
          )
          const metaBefore = yield* inspectMeta(projectionDatabase, namespace)
          const failed = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
            domain: failPrepare(),
          })

          const exit = yield* Effect.exit(failed.rebuild)
          expect(exit._tag).toBe("Failure")
          expect(yield* inspectRows(projectionDatabase, namespace)).toEqual(
            rowsBefore,
          )
          expect(yield* inspectProgress(projectionDatabase, namespace)).toEqual(
            progressBefore,
          )
          expect(yield* inspectMeta(projectionDatabase, namespace)).toEqual(
            metaBefore,
          )
        }),
      ),
  )
})
