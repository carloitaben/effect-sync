import { IndexedDbQueryBuilder } from "@effect/platform-browser"
import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import { IDBDatabase } from "fake-indexeddb"
import { AppProjectionVersion as AccountProjectionVersion } from "../src/app/AppDatabase.ts"
import {
  BookmarkProjection,
  BookmarkProjectionVersion,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import {
  makeProjectionDatabase,
  type AccountProjection,
  type Handle,
  type ProjectionAccess,
} from "../src/replication/browser/AccountProjection.ts"
import {
  makeProjectionMaterializer,
  ProjectionError,
} from "../src/replication/projection/ProjectionMaterializer.ts"
import { ProjectionControls } from "../src/replication/projection/ProjectionSchema.ts"
import {
  bookmark,
  bookmarkMaterializer,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  uniqueDatabase,
  writeLocal,
} from "./bookmark-materializer-harness.ts"

const account = "alice"
beforeAll(installJournalGlobals)

const readStartOwner = (
  owner: AccountProjection<typeof AccountProjectionVersion>,
  cause: Cause.Cause<Error>,
): ProjectionAccess<typeof BookmarkProjectionVersion> => ({
  use: (f) =>
    makeProjectionDatabase(owner).use(BookmarkProjectionVersion)(
      (handle: Handle<typeof BookmarkProjectionVersion>) =>
        f({
          ...handle,
          qb: new Proxy(handle.qb, {
            get: (target, property, receiver) =>
              property === "withTransaction"
                ? () => () => Effect.failCause(cause)
                : Reflect.get(target, property, receiver),
          }),
        }),
    ),
})

const mixedMaterializer = (
  owner: AccountProjection<typeof AccountProjectionVersion>,
  journal: Effect.Success<ReturnType<typeof makeJournal>>,
  cause: Cause.Cause<Error>,
) =>
  makeProjectionMaterializer({
    owner: readStartOwner(owner, cause),
    journal,
    storeId: BookmarkStore.make(account),
    binding: { parse: BookmarkStore.parse, resourceKey: account },
    controls: ProjectionControls,
    domain: BookmarkProjection,
  })

describe("projection read transaction boundaries", () => {
  it.live(
    "preserves transaction body defects and interruption for read queries",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("read-body")
          const journal = yield* makeJournal(
            uniqueDatabase("read-body-journal"),
          )
          const owner = yield* makeOwner(projection)
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
          const healthy = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
          })
          yield* healthy.apply

          // The body defect has the same DOMException name as the closed
          // connection, so only a body-entered guard keeps it a defect.
          const bodyDefect = new DOMException(
            "injected body defect",
            "InvalidStateError",
          )
          const defective = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
            domain: {
              ...BookmarkProjection,
              readRows: () => Effect.die(bodyDefect),
            },
          })
          const defectExit = yield* Effect.exit(defective.all)
          expect(Exit.isFailure(defectExit)).toBe(true)
          if (Exit.isFailure(defectExit)) {
            expect(defectExit.cause.reasons).toHaveLength(1)
            expect(Cause.findErrorOption(defectExit.cause)._tag).toBe("None")
            expect(Cause.squash(defectExit.cause)).toBe(bodyDefect)
          }

          const interrupted = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
            domain: {
              ...BookmarkProjection,
              readRows: () => Effect.interrupt,
            },
          })
          const interruptExit = yield* Effect.exit(interrupted.all)
          expect(Exit.isFailure(interruptExit)).toBe(true)
          if (Exit.isFailure(interruptExit)) {
            expect(Cause.hasInterruptsOnly(interruptExit.cause)).toBe(true)
            expect(Cause.findErrorOption(interruptExit.cause)._tag).toBe("None")
          }
        }),
      ),
  )

  it.live("preserves unrelated transaction-start exceptions as defects", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projection = uniqueDatabase("read-start")
        const journal = yield* makeJournal(uniqueDatabase("read-start-journal"))
        const owner = yield* makeOwner(projection)
        yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
        const materializer = yield* bookmarkMaterializer({
          account,
          owner,
          journal,
        })
        yield* materializer.apply

        const failures: ReadonlyArray<unknown> = [
          new DOMException("unrelated", "InvalidAccessError"),
          Object.assign(new Error("lookalike"), {
            name: "InvalidStateError",
          }),
          new Error("transaction start exploded"),
        ]
        const original = Object.getOwnPropertyDescriptor(
          IDBDatabase.prototype,
          "transaction",
        )
        try {
          for (const failure of failures) {
            IDBDatabase.prototype.transaction = function (..._args) {
              throw failure
            }
            const exit = yield* Effect.exit(materializer.all)
            expect(Exit.isFailure(exit)).toBe(true)
            if (Exit.isFailure(exit)) {
              expect(exit.cause.reasons).toHaveLength(1)
              expect(Cause.findErrorOption(exit.cause)._tag).toBe("None")
              expect(Cause.squash(exit.cause)).toBe(failure)
              expect(exit.cause.reasons.some(Cause.isDieReason)).toBe(true)
            }
          }
        } finally {
          if (original !== undefined)
            Object.defineProperty(
              IDBDatabase.prototype,
              "transaction",
              original,
            )
        }
      }),
    ),
  )

  it.live(
    "preserves a pre-body InvalidStateError die when DOMException is unavailable",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("read-no-dom-exception")
          const journal = yield* makeJournal(
            uniqueDatabase("read-no-dom-exception-journal"),
          )
          const owner = yield* makeOwner(projection)
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
          const materializer = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
          })
          yield* materializer.apply

          const closed = new DOMException(
            "closed connection",
            "InvalidStateError",
          )
          const domExceptionDescriptor = Object.getOwnPropertyDescriptor(
            globalThis,
            "DOMException",
          )
          const transactionDescriptor = Object.getOwnPropertyDescriptor(
            IDBDatabase.prototype,
            "transaction",
          )
          const restore = Effect.sync(() => {
            if (domExceptionDescriptor === undefined)
              Reflect.deleteProperty(globalThis, "DOMException")
            else
              Object.defineProperty(
                globalThis,
                "DOMException",
                domExceptionDescriptor,
              )
            if (transactionDescriptor !== undefined)
              Object.defineProperty(
                IDBDatabase.prototype,
                "transaction",
                transactionDescriptor,
              )
          })
          yield* Effect.gen(function* () {
            IDBDatabase.prototype.transaction = function (..._args) {
              throw closed
            }
            yield* Effect.sync(() => {
              Reflect.deleteProperty(globalThis, "DOMException")
            })
            expect(typeof DOMException).toBe("undefined")
            const exit = yield* Effect.exit(materializer.all)
            expect(Exit.isFailure(exit)).toBe(true)
            if (Exit.isFailure(exit)) {
              expect(exit.cause.reasons).toHaveLength(1)
              expect(Cause.findErrorOption(exit.cause)._tag).toBe("None")
              expect(Cause.squash(exit.cause)).toBe(closed)
              expect(exit.cause.reasons.some(Cause.isDieReason)).toBe(true)
            }
          }).pipe(Effect.ensuring(restore))
          expect(typeof DOMException).toBe("function")
        }),
      ),
  )

  it.live(
    "maps typed native query failures and preserves them in mixed causes",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projection = uniqueDatabase("read-query-error")
          const journal = yield* makeJournal(
            uniqueDatabase("read-query-error-journal"),
          )
          const owner = yield* makeOwner(projection)
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
          const healthy = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
          })
          yield* healthy.apply
          const queryFailure = new IndexedDbQueryBuilder.IndexedDbQueryError({
            reason: "DecodeError",
            cause: new Error("injected decode failure"),
          })
          const failing = yield* bookmarkMaterializer({
            account,
            owner,
            journal,
            domain: {
              ...BookmarkProjection,
              readRows: () =>
                Effect.fail(queryFailure) as unknown as Effect.Effect<
                  ReadonlyArray<BookmarkProjectionRow>,
                  ProjectionError
                >,
            },
          })
          const exit = yield* Effect.exit(failing.all)
          expect(Exit.isFailure(exit)).toBe(true)
          if (Exit.isFailure(exit)) {
            expect(exit.cause.reasons).toHaveLength(1)
            expect(exit.cause.reasons.some(Cause.isDieReason)).toBe(false)
            const failure = Cause.findErrorOption(exit.cause)
            expect(failure._tag).toBe("Some")
            if (failure._tag === "Some") {
              expect(failure.value).toBeInstanceOf(ProjectionError)
              if (failure.value instanceof ProjectionError) {
                expect(failure.value.operation).toBe("read")
                expect(failure.value.cause).toBe(queryFailure)
              }
            }
          }

          const otherDefect = new DOMException(
            "mixed closed connection",
            "InvalidStateError",
          )
          const mixedCauses: ReadonlyArray<{
            readonly cause: Cause.Cause<Error>
            readonly defect: Error | undefined
            readonly interrupt: boolean
          }> = [
            {
              cause: Cause.combine(
                Cause.fail(queryFailure),
                Cause.die(otherDefect),
              ),
              defect: otherDefect,
              interrupt: false,
            },
            {
              cause: Cause.combine(
                Cause.fail(queryFailure),
                Cause.interrupt(1),
              ),
              defect: undefined,
              interrupt: true,
            },
          ]
          for (const { cause, defect, interrupt } of mixedCauses) {
            const materializer = yield* mixedMaterializer(owner, journal, cause)
            const mixedExit = yield* Effect.exit(materializer.all)
            expect(Exit.isFailure(mixedExit)).toBe(true)
            if (Exit.isFailure(mixedExit)) {
              expect(mixedExit.cause.reasons).toHaveLength(2)
              expect(
                mixedExit.cause.reasons.filter(Cause.isInterruptReason),
              ).toHaveLength(interrupt ? 1 : 0)
              const errors = mixedExit.cause.reasons.filter(Cause.isFailReason)
              expect(errors).toHaveLength(1)
              expect(errors[0]?.error).toBeInstanceOf(ProjectionError)
              if (errors[0]?.error instanceof ProjectionError) {
                expect(errors[0].error.operation).toBe("read")
                expect(errors[0].error.cause).toBe(queryFailure)
              }
              const dies = mixedExit.cause.reasons.filter(Cause.isDieReason)
              expect(dies).toHaveLength(defect === undefined ? 0 : 1)
              if (defect !== undefined)
                expect(dies.map((reason) => reason.defect)).toEqual([defect])
            }
          }
        }),
      ),
  )

  it.live("preserves mixed causes at the read transaction start", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projection = uniqueDatabase("read-mixed")
        const journal = yield* makeJournal(uniqueDatabase("read-mixed-journal"))
        const owner = yield* makeOwner(projection)
        const invalidState = new DOMException(
          "closed connection",
          "InvalidStateError",
        )
        const otherDefect = new Error("mixed defect")
        const typedFailure = new Error("mixed typed failure")
        const causes: ReadonlyArray<{
          readonly cause: Cause.Cause<Error>
          readonly hasFails: boolean
          readonly hasInterrupts: boolean
        }> = [
          {
            cause: Cause.combine(
              Cause.die(invalidState),
              Cause.fail(typedFailure),
            ),
            hasFails: true,
            hasInterrupts: false,
          },
          {
            cause: Cause.combine(
              Cause.die(invalidState),
              Cause.die(otherDefect),
            ),
            hasFails: false,
            hasInterrupts: false,
          },
          {
            cause: Cause.combine(Cause.die(invalidState), Cause.interrupt(1)),
            hasFails: false,
            hasInterrupts: true,
          },
        ]
        for (const { cause, hasFails, hasInterrupts } of causes) {
          const materializer = yield* mixedMaterializer(owner, journal, cause)
          const exit = yield* Effect.exit(materializer.all)
          expect(Exit.isFailure(exit)).toBe(true)
          if (Exit.isFailure(exit)) {
            expect(exit.cause.reasons).toHaveLength(2)
            expect(Cause.hasFails(exit.cause)).toBe(hasFails)
            expect(Cause.hasInterrupts(exit.cause)).toBe(hasInterrupts)
            const dies = exit.cause.reasons.filter(Cause.isDieReason)
            expect(dies.map((reason) => reason.defect)).toEqual(
              hasInterrupts
                ? [invalidState]
                : hasFails
                  ? [invalidState]
                  : [invalidState, otherDefect],
            )
            const fails = exit.cause.reasons.filter(Cause.isFailReason)
            if (hasFails)
              expect(fails.map((reason) => reason.error)).toEqual([
                typedFailure,
              ])
            expect(
              exit.cause.reasons.some(
                (reason) =>
                  Cause.isFailReason(reason) &&
                  reason.error instanceof ProjectionError,
              ),
            ).toBe(false)
          }
        }
      }),
    ),
  )
})
