import {
  IndexedDb,
  IndexedDbDatabase,
  type IndexedDbVersion,
} from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventLogMessage } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as MutableRef from "effect/MutableRef"
import * as Option from "effect/Option"
import * as Schedule from "effect/Schedule"
import * as Scheduler from "effect/Scheduler"
import * as Scope from "effect/Scope"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import { makeProjectionWriteGate } from "../src/replication/Projection.ts"
import {
  makeProjectionDatabase,
  ProjectionSessionError,
  type ProjectionSchema,
  type ProjectionSession,
} from "../src/replication/ProjectionDatabase.ts"
import { AccountProjectionSchema } from "../src/sync/AccountProjection.ts"

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

const eventually = <A, E, R>(effect: Effect.Effect<A, E, R>, timeout = 2_000) =>
  Effect.retry(effect, {
    schedule: Schedule.spaced("10 millis"),
    times: Math.ceil(timeout / 10),
  })

const awaitOpening = (owner: {
  readonly session: Effect.Effect<ProjectionSession>
}) =>
  eventually(
    Effect.flatMap(owner.session, (session) =>
      session._tag === "Opening"
        ? Effect.void
        : Effect.fail("owner not opening"),
    ),
  )

const storeId = EventLogMessage.StoreId.make("bookmarks:release")

interface FakeConnection {
  readonly closes: { count: number }
  readonly service: IndexedDbDatabase.IndexedDbDatabase["Service"]
}

const fakeConnection = (): FakeConnection => {
  const closes = { count: 0 }
  const db = {
    version: 4,
    close: () => {
      closes.count += 1
    },
    addEventListener: () => undefined,
    removeEventListener: () => undefined,
  } as unknown as IDBDatabase
  return {
    closes,
    service: {
      database: MutableRef.make(db),
      IDBKeyRange,
      reactivity: { invalidate: () => Effect.void } as never,
      rebuild: Effect.die("native rebuild is not used"),
    },
  }
}

const pendingSchema = (
  gate: Deferred.Deferred<void>,
): ProjectionSchema<IndexedDbVersion.AnyWithProps> => ({
  layer: () =>
    Layer.effect(
      IndexedDbDatabase.IndexedDbDatabase,
      Effect.gen(function* () {
        yield* Deferred.await(gate)
        return fakeConnection().service
      }),
    ),
  getQueryBuilder: Effect.succeed({} as never),
})

const sessionErrorOf = (exit: Exit.Exit<unknown, unknown>) => {
  if (Exit.isSuccess(exit)) return undefined
  const error = Cause.findErrorOption(exit.cause)
  return error._tag === "Some" ? error.value : undefined
}

const expectReleasedAcquire = (
  exit: Exit.Exit<unknown, unknown>,
  label: string,
) => {
  expect(Exit.isFailure(exit), label).toBe(true)
  const error = sessionErrorOf(exit)
  expect(error, label).toBeInstanceOf(ProjectionSessionError)
  if (error instanceof ProjectionSessionError) {
    expect(error.session._tag, label).toBe("Released")
  }
}

const awaitOption = <A, E>(fiber: Fiber.Fiber<A, E>) =>
  Fiber.await(fiber).pipe(Effect.timeoutOption("500 millis"))

/** Public-API facade whose open request can complete after owner release. */
const pendingRequestFacade = () => {
  interface Pending {
    readonly name: string
    readonly version: number | undefined
    readonly fake: FakeRequest
  }
  class FakeRequest extends EventTarget {
    result: IDBDatabase | undefined
    error: DOMException | null = null
    transaction: IDBTransaction | null = null
    onblocked: ((event: Event) => void) | null = null
    onerror: ((event: Event) => void) | null = null
    onupgradeneeded: ((event: Event) => void) | null = null
    onsuccess: ((event: Event) => void) | null = null
    dispatch(type: string, details: Record<string, unknown> = {}) {
      const event = new Event(type)
      Object.defineProperty(event, "target", { value: this })
      Object.assign(event, details)
      const handler = (this as unknown as Record<string, unknown>)[`on${type}`]
      if (typeof handler === "function") handler.call(this, event)
      this.dispatchEvent(event)
    }
  }
  const pending: Array<Pending> = []
  const closes = { count: 0 }
  const factory = {
    open: (name: string, version?: number) => {
      const fake = new FakeRequest()
      pending.push({ name, version, fake })
      return fake as unknown as IDBOpenDBRequest
    },
    deleteDatabase: (name: string) => indexedDB.deleteDatabase(name),
    cmp: (first: IDBValidKey, second: IDBValidKey) =>
      indexedDB.cmp(first, second),
    databases: () => Promise.resolve([]),
  } as unknown as IDBFactory
  const wrapClose = (db: IDBDatabase) => {
    const close = db.close.bind(db)
    db.close = () => {
      closes.count += 1
      close()
    }
  }
  const release = () => {
    const next = pending.shift()
    if (next === undefined) return
    const real =
      next.version === undefined
        ? indexedDB.open(next.name)
        : indexedDB.open(next.name, next.version)
    real.onupgradeneeded = (event) => {
      next.fake.result = real.result
      next.fake.transaction = real.transaction
      wrapClose(real.result)
      next.fake.dispatch("upgradeneeded", {
        oldVersion: event.oldVersion,
        newVersion: event.newVersion,
      })
    }
    real.onsuccess = () => {
      next.fake.result = real.result
      next.fake.transaction = null
      next.fake.dispatch("success")
    }
    real.onerror = () => {
      next.fake.error = real.error
      next.fake.dispatch("error")
    }
    real.onblocked = () => {
      next.fake.dispatch("blocked")
    }
  }
  const fail = (name: string) => {
    const next = pending.shift()
    if (next === undefined) return
    next.fake.error = new DOMException("late failure", name)
    next.fake.dispatch("error")
  }
  return { factory, closes, release, fail }
}

const deleteDatabase = (name: string) =>
  Effect.callback<"deleted" | "blocked" | "error">((resume) => {
    const request = indexedDB.deleteDatabase(name)
    request.onsuccess = () => resume(Effect.succeed("deleted"))
    request.onblocked = () => resume(Effect.succeed("blocked"))
    request.onerror = () => resume(Effect.succeed("error"))
  })

/** Force a cooperative scheduler yield between effect steps (public reference). */
const withBudgetOne = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(Effect.provideService(Scheduler.MaxOpsBeforeYield, 1))

/** Always-yield scheduler with a counter proving it actually preempted. */
const alwaysYieldScheduler = () => {
  const base = new Scheduler.MixedScheduler("sync")
  const yields = { count: 0 }
  const scheduler = {
    executionMode: "sync" as const,
    shouldYield: () => {
      yields.count += 1
      return true
    },
    makeDispatcher: () => base.makeDispatcher(),
  }
  return { scheduler, yields }
}

/**
 * Release while the first open is pending, with two waiters, under the given
 * finalizer strategy. `uninterruptible` does not stop cooperative yields; this
 * proves the retained `released` boolean/post-set guard cannot leave the owner
 * serving a stale `Open` after release.
 */
const releaseWhileOpening = (strategy: "sequential" | "parallel") =>
  Effect.scoped(
    Effect.gen(function* () {
      const gate = yield* Deferred.make<void>()
      const scope = yield* Scope.make(strategy)
      const owner = yield* makeProjectionDatabase({
        database: `p03c-release-yield-${strategy}`,
        schema: pendingSchema(gate),
        indexedDb: fakeIndexedDb,
      }).pipe(Effect.provideService(Scope.Scope, scope))
      const first = yield* Effect.forkScoped(owner.acquire)
      const second = yield* Effect.forkScoped(owner.acquire)
      yield* awaitOpening(owner)
      yield* Scope.close(scope, Exit.void)
      expect((yield* owner.session)._tag).toBe("Released")
      for (const [index, fiber] of [first, second].entries()) {
        const settled = yield* awaitOption(fiber)
        expect(Option.isSome(settled), `waiter ${index}`).toBe(true)
        if (Option.isSome(settled))
          expectReleasedAcquire(settled.value, `waiter ${index}`)
      }
      // The private acquire state must not remain a stale Open.
      expectReleasedAcquire(
        yield* owner.acquire.pipe(Effect.exit),
        "after release",
      )
    }),
  )

describe("account owner release while opening (P1)", () => {
  it.live(
    "scope close while the first open is pending fails every waiter",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const gate = yield* Deferred.make<void>()
          const scope = yield* Scope.make()
          const owner = yield* makeProjectionDatabase({
            database: "p03c-release-pending",
            schema: pendingSchema(gate),
            indexedDb: fakeIndexedDb,
          }).pipe(Effect.provideService(Scope.Scope, scope))
          const first = yield* Effect.forkScoped(owner.acquire)
          const second = yield* Effect.forkScoped(owner.acquire)
          yield* awaitOpening(owner)
          yield* Scope.close(scope, Exit.void)

          expect((yield* owner.session)._tag).toBe("Released")
          const direct = yield* owner.acquire.pipe(
            Effect.exit,
            Effect.timeoutOption("250 millis"),
          )
          expect(Option.isSome(direct)).toBe(true)
          if (Option.isSome(direct))
            expectReleasedAcquire(direct.value, "direct")

          for (const [index, fiber] of [first, second].entries()) {
            const settled = yield* awaitOption(fiber)
            expect(Option.isSome(settled), `waiter ${index}`).toBe(true)
            if (Option.isSome(settled))
              expectReleasedAcquire(settled.value, `waiter ${index}`)
          }
          const again = yield* owner.acquire.pipe(
            Effect.exit,
            Effect.timeoutOption("250 millis"),
          )
          expect(Option.isSome(again)).toBe(true)
          if (Option.isSome(again)) expectReleasedAcquire(again.value, "again")

          // Work submitted through the owner after release fails the same way.
          expectReleasedAcquire(
            yield* owner.use(() => Effect.void).pipe(Effect.exit),
            "use after release",
          )
        }),
      ),
  )

  it.live(
    "a gate first touched while the owner open is pending fails fast",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const gate = yield* Deferred.make<void>()
          const scope = yield* Scope.make()
          const owner = yield* makeProjectionDatabase({
            database: "p03c-release-gate",
            schema: pendingSchema(gate),
            indexedDb: fakeIndexedDb,
          }).pipe(Effect.provideService(Scope.Scope, scope))
          const writeGate = yield* makeProjectionWriteGate({
            database: owner,
            storeId,
            scheduled: Effect.succeed(false),
          })
          const check = yield* Effect.forkScoped(writeGate.check)
          yield* awaitOpening(owner)
          yield* Scope.close(scope, Exit.void)
          const settled = yield* awaitOption(check)
          expect(Option.isSome(settled)).toBe(true)
          if (Option.isSome(settled)) {
            const result = settled.value as Exit.Exit<unknown, unknown>
            expect(Exit.isFailure(result)).toBe(true)
            if (Exit.isFailure(result)) {
              const defect = Cause.findDefect(result.cause)
              expect(defect._tag).toBe("Success")
              if (defect._tag === "Success")
                expect(defect.success).toBeInstanceOf(ProjectionSessionError)
            }
          }
        }),
      ),
  )

  it.live(
    "cancelling one waiter does not kill the shared open or another waiter",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const gate = yield* Deferred.make<void>()
          const scope = yield* Scope.make()
          const owner = yield* makeProjectionDatabase({
            database: "p03c-release-cancel",
            schema: pendingSchema(gate),
            indexedDb: fakeIndexedDb,
          }).pipe(Effect.provideService(Scope.Scope, scope))
          const cancelled = yield* Effect.forkScoped(owner.acquire)
          const survivor = yield* Effect.forkScoped(owner.acquire)
          yield* awaitOpening(owner)
          yield* Fiber.interrupt(cancelled)
          expect((yield* owner.session)._tag).toBe("Opening")
          yield* Deferred.succeed(gate, undefined)
          const settled = yield* Fiber.await(survivor)
          expect(Exit.isSuccess(settled)).toBe(true)
          expect((yield* owner.session)._tag).toBe("Open")
          // The cancelled caller remains cancelled; it did not fail the owner.
          const cancelledResult = yield* Fiber.await(cancelled)
          expect(cancelledResult._tag).toBe("Failure")
        }),
      ),
  )

  it.live("a late successful open is closed and cannot revive the owner", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const facade = pendingRequestFacade()
        const database = "p03c-release-late-success"
        const scope = yield* Scope.make()
        const owner = yield* makeProjectionDatabase({
          database,
          schema: AccountProjectionSchema,
          indexedDb: Layer.succeed(
            IndexedDb.IndexedDb,
            IndexedDb.make({ indexedDB: facade.factory, IDBKeyRange }),
          ),
        }).pipe(Effect.provideService(Scope.Scope, scope))
        const waiter = yield* Effect.forkScoped(owner.acquire)
        yield* awaitOpening(owner)
        yield* Scope.close(scope, Exit.void)
        expect((yield* owner.session)._tag).toBe("Released")

        // Let the native request complete only after the owner was released.
        facade.release()
        yield* eventually(
          Effect.sync(() => facade.closes.count > 0).pipe(
            Effect.flatMap((closed) =>
              closed ? Effect.void : Effect.fail("late connection not closed"),
            ),
          ),
        )
        expect(facade.closes.count).toBe(1)
        expect((yield* owner.session)._tag).toBe("Released")
        expectReleasedAcquire(
          yield* owner.acquire.pipe(Effect.exit),
          "after late success",
        )
        const settled = yield* Fiber.await(waiter)
        expectReleasedAcquire(settled, "late success waiter")
        const deleted = yield* deleteDatabase(database)
        expect(deleted).toBe("deleted")
      }),
    ),
  )

  it.live("a late open error cannot override the Released session", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const facade = pendingRequestFacade()
        const scope = yield* Scope.make()
        const owner = yield* makeProjectionDatabase({
          database: "p03c-release-late-error",
          schema: AccountProjectionSchema,
          indexedDb: Layer.succeed(
            IndexedDb.IndexedDb,
            IndexedDb.make({ indexedDB: facade.factory, IDBKeyRange }),
          ),
        }).pipe(Effect.provideService(Scope.Scope, scope))
        const waiter = yield* Effect.forkScoped(owner.acquire)
        yield* awaitOpening(owner)
        yield* Scope.close(scope, Exit.void)
        facade.fail("VersionError")
        yield* Effect.sleep("20 millis")
        expect((yield* owner.session)._tag).toBe("Released")
        expectReleasedAcquire(
          yield* owner.acquire.pipe(Effect.exit),
          "after late error",
        )
        const settled = yield* Fiber.await(waiter)
        expectReleasedAcquire(settled, "late error waiter")
      }),
    ),
  )

  it.live("budget-1 yields with a sequential scope release two waiters", () =>
    withBudgetOne(releaseWhileOpening("sequential")),
  )

  it.live("budget-1 yields with a parallel scope release two waiters", () =>
    withBudgetOne(releaseWhileOpening("parallel")),
  )

  it.live("an always-yield scheduler cannot revive a released owner", () => {
    const { scheduler, yields } = alwaysYieldScheduler()
    return releaseWhileOpening("parallel").pipe(
      Effect.provideService(Scheduler.Scheduler, scheduler),
      Effect.tap(() =>
        Effect.sync(() => {
          // Proves the custom scheduler actually preempted the run loop.
          expect(yields.count).toBeGreaterThan(0)
        }),
      ),
    )
  })
})
