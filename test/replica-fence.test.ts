import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Fiber from "effect/Fiber"
import { describe, expect, it } from "vitest"
import {
  openReplicaGeneration,
  resetReplicaGeneration,
  withLock,
  withReplicaLease,
  withReplicaGeneration,
  type LockManager,
} from "../src/replication/ReplicaFence.ts"
import { IdentityLockUnavailable } from "../src/replication/ReplicaPlatform.ts"
import {
  fenceJournal,
  makeReplicaLeaseGuard,
} from "../src/sync/BrowserPlatform.ts"

class QueuedLocks implements LockManager {
  private readonly active = new Map<
    string,
    { shared: number; exclusive: boolean }
  >()
  private readonly queue = new Map<
    string,
    Array<{
      mode: "shared" | "exclusive"
      signal?: AbortSignal
      callback: () => unknown
      resolve: (value: unknown) => void
      reject: (cause: unknown) => void
    }>
  >()

  request<A>(
    name: string,
    options: {
      readonly mode: "shared" | "exclusive"
      readonly signal?: AbortSignal
    },
    callback: () => A | PromiseLike<A>,
  ): Promise<A> {
    return new Promise<A>((resolve, reject) => {
      const request = {
        mode: options.mode,
        ...(options.signal === undefined ? {} : { signal: options.signal }),
        callback,
        resolve: resolve as (value: unknown) => void,
        reject,
      }
      const pending = this.queue.get(name) ?? []
      pending.push(request)
      this.queue.set(name, pending)
      const onAbort = () => {
        const index = pending.indexOf(request)
        if (index >= 0) {
          pending.splice(index, 1)
          reject(new DOMException("Aborted", "AbortError"))
          this.pump(name)
        }
      }
      options.signal?.addEventListener("abort", onAbort, { once: true })
      if (options.signal?.aborted) onAbort()
      this.pump(name)
    })
  }

  private pump(name: string): void {
    const state = this.active.get(name) ?? { shared: 0, exclusive: false }
    const pending = this.queue.get(name) ?? []
    if (state.exclusive || pending.length === 0) return
    const head = pending.at(0)
    if (head === undefined) return
    if (head.mode === "exclusive" && state.shared > 0) return
    const next = pending.shift()!
    if (next.signal?.aborted) {
      next.reject(new DOMException("Aborted", "AbortError"))
      this.pump(name)
      return
    }
    if (next.mode === "exclusive") state.exclusive = true
    else state.shared++
    this.active.set(name, state)
    void Promise.resolve()
      .then(next.callback)
      .then(next.resolve, next.reject)
      .finally(() => {
        if (next.mode === "exclusive") state.exclusive = false
        else state.shared--
        if (state.shared === 0 && !state.exclusive) this.active.delete(name)
        this.pump(name)
      })
    if (next.mode === "shared") this.pump(name)
  }
}
const fakeLocks = new QueuedLocks()

describe("withLock", () => {
  it("preserves required services and typed failures", async () => {
    class TestService extends Context.Service<
      TestService,
      { readonly value: number }
    >()("test/ReplicaFence") {}
    const required = Effect.map(TestService, (service) => service.value)
    const failed = Effect.fail("typed")
    const result = await Effect.runPromiseExit(
      withLock(fakeLocks, "test", "shared", required).pipe(
        Effect.provideService(TestService, { value: 42 }),
      ),
    )
    expect(result._tag).toBe("Success")
    expect(
      await Effect.runPromiseExit(
        withLock(fakeLocks, "test", "shared", failed),
      ),
    ).toMatchObject({
      _tag: "Failure",
    })
  })

  it("holds the lock through cancellation finalizers", async () => {
    let markFinalizerStarted!: () => void
    const finalizerStarted = new Promise<void>((resolve) => {
      markFinalizerStarted = resolve
    })
    let finishFinalizer!: () => void
    const finish = new Promise<void>((resolve) => {
      finishFinalizer = resolve
    })
    let lockReleased = false
    let markLockReleased!: () => void
    const requestSettled = new Promise<void>((resolve) => {
      markLockReleased = resolve
    })
    const locks = {
      request: async <A>(
        _name: string,
        _options: {
          readonly mode: "shared" | "exclusive"
          readonly signal?: AbortSignal
        },
        callback: () => A | PromiseLike<A>,
      ) => {
        try {
          return await callback()
        } finally {
          lockReleased = true
          markLockReleased()
        }
      },
    }
    const operation = Effect.never.pipe(
      Effect.ensuring(
        Effect.promise(() => {
          markFinalizerStarted()
          return finish
        }),
      ),
    )
    const fiber = Effect.runForkWith(Context.empty())(
      withLock(locks, "test", "exclusive", operation),
    )
    const interrupt = Effect.runPromise(Fiber.interrupt(fiber))
    await finalizerStarted
    expect(lockReleased).toBe(false)
    finishFinalizer()
    await interrupt
    await requestSettled
    expect(lockReleased).toBe(true)
  })

  it("cancels a queued request before its guarded effect can start", async () => {
    let release!: () => void
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    let entered!: () => void
    const acquired = new Promise<void>((resolve) => {
      entered = resolve
    })
    let ran = false
    const holder = Effect.runForkWith(Context.empty())(
      withLock(
        fakeLocks,
        "queued",
        "exclusive",
        Effect.promise(() => {
          entered()
          return gate
        }),
      ),
    )
    await acquired
    const queued = Effect.runForkWith(Context.empty())(
      withLock(
        fakeLocks,
        "queued",
        "exclusive",
        Effect.sync(() => {
          ran = true
        }),
      ),
    )
    await Effect.runPromise(Fiber.interrupt(queued))
    release()
    await Effect.runPromise(Fiber.join(holder))
    expect(ran).toBe(false)
  })

  it("fails closed when locks are unavailable", async () => {
    expect(
      await Effect.runPromiseExit(
        withLock(undefined, "account", "exclusive", Effect.void),
      ),
    ).toMatchObject({ _tag: "Failure" })
    expect(IdentityLockUnavailable).toBeDefined()
  })
})

describe("replica generations", () => {
  it("uses the current generation for shared work and advances it on reset", async () => {
    let generation: string | undefined
    const store = {
      read: async () => generation,
      write: async (_name: string, value: string) => {
        generation = value
      },
    }
    const before = await Effect.runPromise(
      withReplicaGeneration(fakeLocks, store, "logical-db", (database, token) =>
        Effect.succeed({ database, token }),
      ),
    )
    expect(before).toEqual({ database: "logical-db:0", token: "0" })
    expect(
      await Effect.runPromise(
        resetReplicaGeneration(fakeLocks, store, "logical-db"),
      ),
    ).toBe("1")
    const after = await Effect.runPromise(
      withReplicaGeneration(fakeLocks, store, "logical-db", (database, token) =>
        Effect.succeed({ database, token }),
      ),
    )
    expect(after).toEqual({ database: "logical-db:1", token: "1" })
  })

  it("increments beyond safe integers and rejects corrupt metadata", async () => {
    let generation: string | undefined = "9007199254740991"
    const store = {
      read: async () => generation,
      write: async (_name: string, value: string) => {
        generation = value
      },
    }
    expect(
      await Effect.runPromise(
        resetReplicaGeneration(fakeLocks, store, "large"),
      ),
    ).toBe("9007199254740992")
    generation = "01"
    expect(
      await Effect.runPromiseExit(
        resetReplicaGeneration(fakeLocks, store, "corrupt"),
      ),
    ).toMatchObject({ _tag: "Failure" })
  })

  it("rejects stale leases after reset and reopen while allowing other keys", async () => {
    const values = new Map<string, string>()
    const store = {
      read: async (name: string) => values.get(name),
      write: async (name: string, value: string) => {
        values.set(name, value)
      },
    }
    const lease = await Effect.runPromise(
      openReplicaGeneration(fakeLocks, store, "alpha"),
    )
    await Effect.runPromise(resetReplicaGeneration(fakeLocks, store, "alpha"))
    expect(
      await Effect.runPromiseExit(
        withReplicaLease(
          fakeLocks,
          store,
          "alpha",
          lease,
          Effect.succeed("write"),
        ),
      ),
    ).toMatchObject({ _tag: "Failure" })
    const beta = await Effect.runPromise(
      openReplicaGeneration(fakeLocks, store, "beta"),
    )
    expect(beta.database).toBe("beta:0")
    const reopened = await Effect.runPromise(
      openReplicaGeneration(fakeLocks, store, "alpha"),
    )
    expect(reopened.database).toBe("alpha:1")
  })

  it("holds the generation fence across upload, acknowledgement, and finalizers", async () => {
    let generation: string | undefined
    const store = {
      read: async () => generation,
      write: async (_name: string, value: string) => {
        generation = value
      },
    }
    const lease = await Effect.runPromise(
      openReplicaGeneration(fakeLocks, store, "upload"),
    )
    let finish!: () => void
    const finalizerGate = new Promise<void>((resolve) => {
      finish = resolve
    })
    let markFinalizer!: () => void
    const finalizerStarted = new Promise<void>((resolve) => {
      markFinalizer = resolve
    })
    const effects: Array<string> = []
    const upload = withReplicaLease(
      fakeLocks,
      store,
      "upload",
      lease,
      Effect.sync(() => effects.push("remote-write")).pipe(
        Effect.andThen(Effect.sync(() => effects.push("journal-ack"))),
        Effect.ensuring(
          Effect.promise(() => {
            markFinalizer()
            return finalizerGate
          }),
        ),
      ),
    )
    const running = Effect.runForkWith(Context.empty())(upload)
    await finalizerStarted
    const reset = Effect.runPromise(
      resetReplicaGeneration(fakeLocks, store, "upload"),
    )
    await Promise.resolve()
    expect(generation).toBeUndefined()
    finish()
    await Effect.runPromise(Fiber.join(running))
    expect(await reset).toBe("1")
    expect(effects).toEqual(["remote-write", "journal-ack"])
    expect(
      await Effect.runPromiseExit(
        withReplicaLease(fakeLocks, store, "upload", lease, Effect.void),
      ),
    ).toMatchObject({ _tag: "Failure" })
  })

  it("fences real journal upload and ack as one reset-blocking operation", async () => {
    const values = new Map<string, string>()
    const store = {
      read: async (name: string) => values.get(name),
      write: async (name: string, value: string) => {
        values.set(name, value)
      },
    }
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const finalizerGate = yield* Deferred.make<void>()
          const finalizerStarted = yield* Deferred.make<void>()
          const uploadBegun = yield* Deferred.make<void>()
          const effects: Array<string> = []
          const native = yield* EventJournal.makeMemory
          const base = yield* openReplicaGeneration(
            fakeLocks,
            store,
            "journal-upload",
          )
          const lease = {
            ...base,
            logicalDatabase: "journal-upload",
            guard: makeReplicaLeaseGuard(
              fakeLocks,
              store,
              "journal-upload",
              base,
            ),
            reset: resetReplicaGeneration(fakeLocks, store, "journal-upload"),
            assertCurrent: Effect.void,
          }
          const journal = fenceJournal(native, lease)
          yield* journal.write({
            event: "local",
            primaryKey: "key",
            payload: new Uint8Array(),
            effect: () => Effect.void,
          })
          const remoteId = EventJournal.makeRemoteIdUnsafe()
          const upload = journal.withRemoteUncommited(remoteId, (entries) =>
            Effect.sync(() => {
              effects.push("remote-upload")
            }).pipe(
              Effect.andThen(Deferred.succeed(uploadBegun, undefined)),
              Effect.andThen(
                journal.writeRemoteAcks({
                  remoteId,
                  firstSequence: 1,
                  acks: [{ entryId: entries[0].id, sequence: 1 }],
                }),
              ),
              Effect.ensuring(
                Deferred.succeed(finalizerStarted, undefined).pipe(
                  Effect.andThen(Deferred.await(finalizerGate)),
                ),
              ),
            ),
          )
          const running = yield* Effect.forkScoped(upload)
          yield* Deferred.await(uploadBegun)
          yield* Deferred.await(finalizerStarted)
          const reset = yield* Effect.forkScoped(
            resetReplicaGeneration(fakeLocks, store, "journal-upload"),
          )
          yield* Effect.promise(() => Promise.resolve())
          expect(values.get("journal-upload")).toBeUndefined()
          yield* Deferred.succeed(finalizerGate, undefined)
          yield* Fiber.join(running)
          const currentGeneration = yield* Fiber.join(reset)
          expect(currentGeneration).toBe("1")
          expect(effects).toEqual(["remote-upload"])
          const staleWrite = yield* Effect.exit(
            journal.write({
              event: "stale",
              primaryKey: "key",
              payload: new Uint8Array(),
              effect: () => Effect.void,
            }),
          )
          expect(staleWrite).toMatchObject({ _tag: "Failure" })
        }),
      ),
    )
  })

  it("serializes reset behind a shared operation until its finalizer completes", async () => {
    let generation: string | undefined
    const store = {
      read: async () => generation,
      write: async (_name: string, value: string) => {
        generation = value
      },
    }
    let finish!: () => void
    const finalizerGate = new Promise<void>((resolve) => {
      finish = resolve
    })
    let markFinalizer!: () => void
    const finalizerStarted = new Promise<void>((resolve) => {
      markFinalizer = resolve
    })
    let markOperationStarted!: () => void
    const operationStarted = new Promise<void>((resolve) => {
      markOperationStarted = resolve
    })
    const operation = Effect.sync(() => {
      markOperationStarted()
    }).pipe(
      Effect.andThen(Effect.never),
      Effect.ensuring(
        Effect.promise(() => {
          markFinalizer()
          return finalizerGate
        }),
      ),
    )
    const running = Effect.runForkWith(Context.empty())(
      withReplicaGeneration(fakeLocks, store, "serial", () => operation),
    )
    await operationStarted
    const cancel = Effect.runPromise(Fiber.interrupt(running))
    await finalizerStarted
    const reset = Effect.runPromise(
      resetReplicaGeneration(fakeLocks, store, "serial"),
    )
    await Promise.resolve()
    expect(generation).toBeUndefined()
    finish()
    await cancel
    expect(await reset).toBe("1")
  })
})
