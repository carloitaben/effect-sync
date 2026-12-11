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
import type { ProjectionDomain } from "../src/replication/projection/ProjectionMaterializer.ts"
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

describe("projection commit handoff", () => {
  for (const populated of [false, true]) {
    it.live(
      `${populated ? "nonempty" : "empty"} commit completes publication before interruption`,
      () =>
        Effect.scoped(
          Effect.gen(function* () {
            const projection = uniqueDatabase("commit-handoff")
            const journal = yield* makeJournal(
              uniqueDatabase("commit-handoff-journal"),
            )
            const owner = yield* makeOwner(projection)
            if (populated)
              yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
            const materializer = yield* bookmarkMaterializer({
              account,
              owner,
              journal,
            })
            const notifications = yield* Ref.make(0)
            const observed = yield* Deferred.make<void>()
            const subscriber = materializer.changes.pipe(
              Stream.runForEach(() =>
                Effect.gen(function* () {
                  yield* Ref.update(notifications, (count) => count + 1)
                  yield* Deferred.succeed(observed, undefined)
                }),
              ),
            )
            yield* Effect.forkScoped(subscriber, { startImmediately: true })

            const original = IDBObjectStore.prototype.put
            let fiber: Fiber.Fiber<unknown, unknown> | undefined
            let injected = false
            IDBObjectStore.prototype.put = function (value, ...args) {
              const result = original.call(this, value, ...args)
              if (
                this.name === "projection-meta" &&
                (value as { namespace?: string }).namespace === namespace &&
                fiber !== undefined
              ) {
                injected = true
                this.transaction.addEventListener(
                  "complete",
                  () => fiber?.interruptUnsafe(),
                  { once: true },
                )
              }
              return result
            }
            try {
              fiber = yield* Effect.forkScoped(materializer.apply, {
                startImmediately: true,
              })
              const exit = yield* Fiber.await(fiber)
              expect(exit._tag).toBe("Failure")
              yield* Deferred.await(observed)
              expect(injected).toBe(true)
              expect(yield* inspectMeta(projection, namespace)).toMatchObject({
                revision: 1,
              })
              expect(
                yield* inspectProgress(projection, namespace),
              ).toHaveLength(populated ? 1 : 0)
              expect(
                (yield* inspectRows(projection, namespace)).map(
                  (row) => row.characterId,
                ),
              ).toEqual(populated ? ["fox"] : [])
              expect(yield* Ref.get(notifications)).toBe(1)
              yield* materializer.apply
              expect(yield* Ref.get(notifications)).toBe(1)
            } finally {
              IDBObjectStore.prototype.put = original
            }
          }),
        ),
    )
  }

  it.live("keeps the transaction body interruptible before commit", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projection = uniqueDatabase("body-interruption")
        const journal = yield* makeJournal(
          uniqueDatabase("body-interruption-journal"),
        )
        const owner = yield* makeOwner(projection)
        yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
        const entered = yield* Deferred.make<void>()
        const release = yield* Deferred.make<void>()
        const interruptedWrite = yield* Ref.make(false)
        const domain: ProjectionDomain<
          typeof import("../src/bookmarks/BookmarkProjection.ts").BookmarkProjectionVersion,
          BookmarkProjectionRow
        > = {
          ...BookmarkProjection,
          writeRows: (qb, target, changes) =>
            Effect.gen(function* () {
              yield* Deferred.succeed(entered, undefined)
              yield* Deferred.await(release)
              yield* BookmarkProjection.writeRows(qb, target, changes)
            }).pipe(Effect.onInterrupt(() => Ref.set(interruptedWrite, true))),
        }
        const materializer = yield* bookmarkMaterializer({
          account,
          owner,
          journal,
          domain,
        })
        const fiber = yield* Effect.forkScoped(materializer.apply, {
          startImmediately: true,
        })
        yield* Deferred.await(entered)
        fiber.interruptUnsafe()
        try {
          const exit = yield* Fiber.await(fiber)
          expect(exit).toMatchObject({ _tag: "Failure" })
          expect(yield* Ref.get(interruptedWrite)).toBe(true)
          expect(yield* inspectRows(projection, namespace)).toEqual([])
          expect(yield* inspectProgress(projection, namespace)).toEqual([])
          expect(yield* inspectMeta(projection, namespace)).toBeUndefined()
        } finally {
          yield* Deferred.succeed(release, undefined)
        }
      }),
    ),
  )
})
