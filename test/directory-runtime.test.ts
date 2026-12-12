import { describe, expect, it, vi } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { indexedDB } from "fake-indexeddb"
import { DirectoryCacheTable } from "../src/directory/Cache.ts"
import { makeClientDirectory } from "../src/directory/Client.ts"
import { LocalProjectionError } from "../src/directory/LocalProjection.ts"
import * as DirectoryRuntime from "../src/directory/Runtime.ts"
import {
  makeTestCache,
  snapshotOf,
  uniqueDatabase,
} from "./directory-cache-harness.ts"
import { check, eventually } from "./harness.ts"

const memory = () => {
  const values = new Map<string, string>()
  const service = KeyValueStore.makeStringOnly({
    get: (key) => Effect.sync(() => values.get(key)),
    set: (key, value) => Effect.sync(() => void values.set(key, value)),
    remove: (key) => Effect.sync(() => void values.delete(key)),
    clear: Effect.sync(() => values.clear()),
    size: Effect.sync(() => values.size),
    keys: Effect.sync(() => [...values.keys()]),
  })
  return Layer.succeed(KeyValueStore.KeyValueStore, service)
}

class TestBroadcastChannel extends EventTarget {
  static instances: Array<TestBroadcastChannel> = []
  readonly messages: Array<unknown> = []
  constructor(_name: string) {
    super()
    TestBroadcastChannel.instances.push(this)
  }
  postMessage(message: unknown) {
    this.messages.push(message)
  }
  close() {}
}

const fox = {
  id: "fox",
  name: "Fox",
  species: "red fox",
  status: "draft" as const,
  isArchived: false,
  role: "owner" as const,
}

describe("directory runtime lifecycle", () => {
  it.live(
    "refreshes and reloads on visibility/online signal without opening journals",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          let visibility: DocumentVisibilityState = "visible"
          let online = true
          const documentTarget = new EventTarget()
          Object.defineProperty(documentTarget, "visibilityState", {
            get: () => visibility,
          })
          const fetchStub = vi.fn(async (input: RequestInfo | URL) => {
            const url =
              input instanceof Request
                ? input.url
                : input instanceof URL
                  ? input.href
                  : input
            if (!url.endsWith("/directory"))
              throw new Error(`Unexpected request: ${url}`)
            return new Response(
              JSON.stringify({
                _tag: "Snapshot",
                userId: "test-user",
                rows: [fox],
              }),
              { status: 200, headers: { "content-type": "application/json" } },
            )
          })
          vi.stubGlobal("document", documentTarget)
          vi.stubGlobal("navigator", {
            get onLine() {
              return online
            },
          })
          vi.stubGlobal("window", new EventTarget())
          vi.stubGlobal("BroadcastChannel", TestBroadcastChannel)
          vi.stubGlobal("fetch", fetchStub)

          let journalOpens = 0
          try {
            const { cache } = yield* makeTestCache({
              database: uniqueDatabase("runtime"),
              userId: "test-user",
            })
            const runtime = yield* DirectoryRuntime.makeDirectoryRuntime(
              { serverUrl: "https://directory.test", userId: "test-user" },
              {
                cache,
                projection: {
                  persistent: memory(),
                  journal: () => {
                    journalOpens += 1
                    return EventJournal.layerMemory
                  },
                },
              },
            )
            yield* eventually(check(() => expect(fetchStub).toHaveBeenCalled()))
            expect(journalOpens).toBe(0)
            yield* eventually(
              SubscriptionRef.get(runtime.service.state).pipe(
                Effect.flatMap((state) =>
                  check(() => expect(state.rows).toEqual([fox])),
                ),
              ),
            )

            visibility = "hidden"
            document.dispatchEvent(new Event("visibilitychange"))
            yield* runtime.refresh()
            expect(fetchStub).toHaveBeenCalledTimes(1)

            visibility = "visible"
            yield* runtime.refresh()
            expect(fetchStub).toHaveBeenCalledTimes(2)

            online = false
            window.dispatchEvent(new Event("offline"))
            yield* runtime.refresh()
            expect(fetchStub).toHaveBeenCalledTimes(2)

            online = true
            yield* runtime.refresh()
            expect(fetchStub).toHaveBeenCalledTimes(3)
            expect(journalOpens).toBe(0)
          } finally {
            vi.unstubAllGlobals()
          }
        }),
      ),
  )

  it.live("a peer hint reloads only the cache table", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const documentTarget = new EventTarget()
        Object.defineProperty(documentTarget, "visibilityState", {
          get: () => "visible",
        })
        const fetchStub = vi.fn(
          async () =>
            new Response(
              JSON.stringify({ _tag: "Snapshot", userId: "alice", rows: [] }),
              { status: 200, headers: { "content-type": "application/json" } },
            ),
        )
        vi.stubGlobal("document", documentTarget)
        vi.stubGlobal("navigator", { onLine: true })
        vi.stubGlobal("window", new EventTarget())
        vi.stubGlobal("BroadcastChannel", TestBroadcastChannel)
        vi.stubGlobal("fetch", fetchStub)
        TestBroadcastChannel.instances = []

        let journalOpens = 0
        try {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("hint"),
            userId: "alice",
          })
          const runtime = yield* DirectoryRuntime.makeDirectoryRuntime(
            { serverUrl: "https://directory.test", userId: "alice" },
            {
              cache,
              projection: {
                persistent: memory(),
                journal: () => {
                  journalOpens += 1
                  return EventJournal.layerMemory
                },
              },
            },
          )
          yield* Effect.yieldNow

          const peer = yield* makeTestCache({ database, userId: "alice" })
          const request = yield* peer.cache.beginSnapshot
          yield* peer.cache.commitSnapshot(
            request,
            snapshotOf("alice", { ...fox, name: "Peer canonical" }),
          )
          const channel = TestBroadcastChannel.instances[0]
          expect(channel).toBeDefined()
          channel!.dispatchEvent(
            new MessageEvent("message", {
              data: { type: "directory-projection", characterId: "fox" },
            }),
          )
          yield* eventually(
            check(() =>
              expect(
                Effect.runSync(SubscriptionRef.get(runtime.service.state))
                  .rows[0]?.name,
              ).toBe("Peer canonical"),
            ),
          )
          expect(journalOpens).toBe(0)
        } finally {
          vi.unstubAllGlobals()
        }
      }),
    ),
  )

  it.live(
    "a corrupt cache leaves background refresh visibly errored without a defect",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const documentTarget = new EventTarget()
          Object.defineProperty(documentTarget, "visibilityState", {
            get: () => "visible",
          })
          vi.stubGlobal("document", documentTarget)
          vi.stubGlobal("navigator", { onLine: true })
          vi.stubGlobal("window", new EventTarget())
          vi.stubGlobal("BroadcastChannel", TestBroadcastChannel)
          TestBroadcastChannel.instances = []

          try {
            const { cache, database } = yield* makeTestCache({
              database: uniqueDatabase("runtime-invalid"),
              userId: "alice",
            })
            let fetches = 0
            const runtime = yield* DirectoryRuntime.makeDirectoryRuntime(
              { serverUrl: "https://directory.test", userId: "alice" },
              {
                cache,
                projection: {
                  persistent: memory(),
                  journal: () => EventJournal.layerMemory,
                },
                fetchSnapshot: () =>
                  Effect.sync(() => {
                    fetches += 1
                    return snapshotOf("alice", fox)
                  }),
              },
            )
            yield* eventually(
              check(() =>
                expect(
                  Effect.runSync(SubscriptionRef.get(runtime.service.state))
                    .rows,
                ).toEqual([fox]),
              ),
            )

            const corrupt = {
              key: "directory",
              snapshot: "not-an-array",
              snapshotKnown: true,
              overlays: [],
              counter: "10",
              lastAppliedSnapshotTicket: 9,
            }
            yield* writeRawDirectory(database, corrupt)
            const fetchesBefore = fetches
            // A typed CacheInvalid is swallowed by the background refresh; it
            // must persist the visible error, never defect, and never fetch.
            yield* eventually(
              Effect.gen(function* () {
                yield* runtime.refresh()
                const state = yield* SubscriptionRef.get(runtime.service.state)
                expect(state.error).toMatchObject({ _tag: "CacheInvalid" })
                expect(state.loading).toBe(false)
              }),
            )
            expect(fetches).toBe(fetchesBefore)
            expect(yield* readRawDirectory(database)).toEqual(corrupt)
          } finally {
            vi.unstubAllGlobals()
          }
        }),
      ),
  )

  it.live(
    "keeps the corrupt-cache block when the active binding reports a failure",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const documentTarget = new EventTarget()
          Object.defineProperty(documentTarget, "visibilityState", {
            get: () => "visible",
          })
          vi.stubGlobal("document", documentTarget)
          vi.stubGlobal("navigator", { onLine: true })
          vi.stubGlobal("window", new EventTarget())
          vi.stubGlobal("BroadcastChannel", TestBroadcastChannel)
          TestBroadcastChannel.instances = []

          try {
            const { cache, database } = yield* makeTestCache({
              database: uniqueDatabase("runtime-keep-invalid"),
              userId: "alice",
            })
            // A successful snapshot creates the schema and one valid row.
            const seed = yield* makeClientDirectory({
              serverUrl: "https://directory.test",
              userId: "alice",
              cache,
              fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
            })
            yield* seed.refreshSnapshot()

            const corrupt = {
              key: "directory",
              snapshot: "not-an-array",
              snapshotKnown: true,
              overlays: [],
              counter: "10",
              lastAppliedSnapshotTicket: 9,
            }
            yield* writeRawDirectory(database, corrupt)

            const runtime = yield* DirectoryRuntime.makeDirectoryRuntime(
              { serverUrl: "https://directory.test", userId: "alice" },
              {
                cache: (yield* makeTestCache({ database, userId: "alice" }))
                  .cache,
                projection: {
                  persistent: memory(),
                  journal: () => EventJournal.layerMemory,
                },
                fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
              },
            )
            const state = () => SubscriptionRef.get(runtime.service.state)
            yield* eventually(
              check(() =>
                expect(Effect.runSync(state()).error).toMatchObject({
                  _tag: "CacheInvalid",
                }),
              ),
            )

            // The active binding reports a journal failure through the real
            // reporter. It must keep the manual derived-reset guidance instead
            // of downgrading it to the generic unavailable error.
            const reported = yield* Deferred.make<void>()
            yield* Effect.forkScoped(
              DirectoryRuntime.bindActiveCharacter(
                {
                  service: runtime.service,
                  readPendingScalar: () =>
                    Effect.fail(
                      new LocalProjectionError({
                        operation: "journal",
                        cause: "journal read failed",
                      }),
                    ),
                  reportFailure: (cause) =>
                    runtime
                      .reportFailure(cause)
                      .pipe(
                        Effect.andThen(Deferred.succeed(reported, undefined)),
                      ),
                  publishProjection: () => Effect.void,
                  refresh: runtime.refresh,
                },
                {
                  scalarCommits: Effect.succeed(0),
                  scalarCommitChanges: Stream.never,
                  syncChanges: Stream.never,
                  readPersistedPresence: Effect.die("must not read presence"),
                },
                "fox",
              ).pipe(Effect.andThen(Effect.never)),
            )
            yield* Deferred.await(reported)
            expect(Effect.runSync(state()).error).toMatchObject({
              _tag: "CacheInvalid",
            })
            // A reported cause that is itself an invalid-cache error cannot
            // replace the visible block either.
            yield* runtime.reportFailure(Cause.fail({ _tag: "CacheInvalid" }))
            expect(Effect.runSync(state()).error).toMatchObject({
              _tag: "CacheInvalid",
            })

            // A valid cache and snapshot clear the block through the ordinary
            // refresh path.
            yield* writeRawDirectory(database, {
              key: "directory",
              snapshot: [],
              snapshotKnown: false,
              overlays: [],
              counter: 0,
              lastAppliedSnapshotTicket: 0,
            })
            yield* eventually(
              Effect.gen(function* () {
                yield* runtime.refresh()
                expect(Effect.runSync(state()).error).toBeUndefined()
              }),
            )
            expect(Effect.runSync(state()).rows).toEqual([fox])

            // Generic failures keep the existing unavailable presentation.
            yield* runtime.reportFailure(Cause.fail("storage failed"))
            expect(Effect.runSync(state()).error).toMatchObject({
              _tag: "Unavailable",
            })
          } finally {
            vi.unstubAllGlobals()
          }
        }),
      ),
  )
})

const writeRawDirectory = (database: string, value: unknown) =>
  Effect.callback<void, never>((resume) => {
    const request = indexedDB.open(database)
    request.onerror = () => resume(Effect.die(request.error))
    request.onsuccess = () => {
      const connection = request.result
      const transaction = connection.transaction(
        DirectoryCacheTable.tableName,
        "readwrite",
      )
      transaction.objectStore(DirectoryCacheTable.tableName).put(value)
      transaction.oncomplete = () => {
        connection.close()
        resume(Effect.void)
      }
      transaction.onerror = () => {
        connection.close()
        resume(Effect.die(transaction.error))
      }
    }
  })

const readRawDirectory = (database: string) =>
  Effect.callback<Record<string, unknown>, never>((resume) => {
    const request = indexedDB.open(database)
    request.onerror = () => resume(Effect.die(request.error))
    request.onsuccess = () => {
      const connection = request.result
      const read = connection
        .transaction(DirectoryCacheTable.tableName, "readonly")
        .objectStore(DirectoryCacheTable.tableName)
        .get("directory")
      read.onsuccess = () => {
        connection.close()
        resume(Effect.succeed(read.result as Record<string, unknown>))
      }
      read.onerror = () => {
        connection.close()
        resume(Effect.die(read.error))
      }
    }
  })
