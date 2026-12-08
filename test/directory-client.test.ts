import { describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import * as Fiber from "effect/Fiber"
import * as Queue from "effect/Queue"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { indexedDB } from "fake-indexeddb"
import { DirectoryCacheTable } from "../src/directory/Cache.ts"
import {
  makeClientDirectory,
  type ClientDirectory,
} from "../src/directory/Client.ts"
import {
  makeTestCache,
  snapshotOf,
  uniqueDatabase,
} from "./directory-cache-harness.ts"

const fox = {
  id: "fox",
  name: "Fox",
  species: "red fox",
  status: "draft" as const,
  isArchived: false,
  role: "owner" as const,
}
const foxCharacter = {
  id: "fox",
  name: "Fox",
  species: "red fox",
  status: "draft" as const,
  isArchived: false,
}

const make = (options: {
  readonly cache: Parameters<typeof makeClientDirectory>[0]["cache"]
  readonly fetchSnapshot: () => Effect.Effect<unknown, unknown>
  readonly userId?: string
}) =>
  makeClientDirectory({
    serverUrl: "https://example.test/app/",
    userId: options.userId ?? "alice",
    cache: options.cache,
    fetchSnapshot: options.fetchSnapshot,
  })

const stateOf = (client: ClientDirectory) => SubscriptionRef.get(client.state)

const pendingFetch = () =>
  Effect.gen(function* () {
    const started = yield* Queue.unbounded<number>()
    const waiting: Array<Deferred.Deferred<unknown>> = []
    const fetchSnapshot = () =>
      Effect.gen(function* () {
        const deferred = yield* Deferred.make<unknown>()
        waiting.push(deferred)
        yield* Queue.offer(started, waiting.length - 1)
        return yield* Deferred.await(deferred)
      })
    return { started, waiting, fetchSnapshot }
  })

describe("client directory over the durable cache", () => {
  it.live(
    "scopes persisted snapshots by account, then queries cached rows",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const database = uniqueDatabase("scope")
          const alice = yield* makeTestCache({ database })
          const first = yield* make({
            cache: alice.cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* first.refreshSnapshot()
          const bob = yield* makeTestCache({ userId: "bob" })
          const other = yield* make({
            cache: bob.cache,
            userId: "bob",
            fetchSnapshot: () => Effect.succeed(snapshotOf("bob")),
          })
          expect(
            (yield* first.query({ search: "FOX" })).map((row) => row.id),
          ).toEqual(["fox"])
          expect((yield* stateOf(other)).rows).toEqual([])

          const reopened = yield* makeTestCache({ database })
          const reloaded = yield* make({
            cache: reopened.cache,
            fetchSnapshot: () => Effect.die("network"),
          })
          expect((yield* stateOf(reloaded)).rows).toEqual([fox])
          expect(yield* reloaded.membership("fox")).toEqual({
            _tag: "Member",
            role: "owner",
          })
        }),
      ),
  )

  it.live(
    "distinguishes an uninitialized cache from an authoritative empty snapshot",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("empty"),
          })
          const initial = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice")),
          })
          expect((yield* stateOf(initial)).snapshotKnown).toBe(false)
          yield* initial.refreshSnapshot()
          expect((yield* stateOf(initial)).snapshotKnown).toBe(true)
          const reopened = yield* makeTestCache({ database })
          const reloaded = yield* make({
            cache: reopened.cache,
            fetchSnapshot: () => Effect.die("unused"),
          })
          expect((yield* stateOf(reloaded)).snapshotKnown).toBe(true)
          expect((yield* stateOf(reloaded)).rows).toEqual([])
        }),
      ),
  )

  it.live("derives membership only from an accepted full snapshot", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { cache } = yield* makeTestCache({
          database: uniqueDatabase("membership"),
        })
        let fetch: Effect.Effect<unknown, unknown> = Effect.succeed(
          snapshotOf("alice"),
        )
        const client = yield* make({ cache, fetchSnapshot: () => fetch })
        expect(yield* client.membership("fox")).toEqual({ _tag: "Unknown" })
        yield* client.refreshSnapshot()
        expect(yield* client.membership("fox")).toEqual({ _tag: "Revoked" })

        fetch = Effect.succeed(snapshotOf("alice", fox))
        yield* client.refreshSnapshot()
        expect(yield* client.membership("fox")).toEqual({
          _tag: "Member",
          role: "owner",
        })
        yield* client.applyLocalProjection("fox", { _tag: "removed" }, true)
        expect((yield* stateOf(client)).rows).toEqual([])
        expect(yield* client.membership("fox")).toEqual({
          _tag: "Member",
          role: "owner",
        })

        fetch = Effect.succeed({ ...snapshotOf("alice"), _tag: "Query" })
        expect(yield* client.refreshSnapshot().pipe(Effect.flip)).toMatchObject(
          { _tag: "Unavailable" },
        )
        fetch = Effect.succeed(snapshotOf("bob", fox))
        expect(yield* client.refreshSnapshot().pipe(Effect.flip)).toMatchObject(
          { _tag: "AccountMismatch" },
        )
        fetch = Effect.fail("offline")
        expect(yield* client.refreshSnapshot().pipe(Effect.flip)).toMatchObject(
          { _tag: "Unavailable" },
        )
        expect(yield* client.membership("fox")).toEqual({
          _tag: "Member",
          role: "owner",
        })
      }),
    ),
  )

  it.live(
    "persists pending edits and tombstones, retaining snapshot role",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("pending"),
          })
          const client = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* client.refreshSnapshot()
          yield* client.applyLocalProjection(
            "fox",
            { _tag: "base", row: { ...foxCharacter, name: "Vixen" } },
            true,
          )
          expect((yield* stateOf(client)).rows[0]).toMatchObject({
            name: "Vixen",
            role: "owner",
          })
          const reopened = yield* makeTestCache({ database })
          const reloaded = yield* make({
            cache: reopened.cache,
            fetchSnapshot: () => Effect.die("unused"),
          })
          expect((yield* stateOf(reloaded)).pendingIds).toEqual(["fox"])
          yield* reloaded.applyLocalProjection("fox", { _tag: "removed" }, true)
          expect((yield* stateOf(reloaded)).rows).toEqual([])
        }),
      ),
  )

  it.live(
    "rejects unknown identities without granting directory membership",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache } = yield* makeTestCache({
            database: uniqueDatabase("unknown"),
          })
          const client = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice")),
          })
          yield* client.refreshSnapshot()
          const result = yield* client
            .applyLocalProjection(
              "intruder",
              { _tag: "base", row: foxCharacter },
              true,
            )
            .pipe(Effect.flip)
          expect(result._tag).toBe("UnknownCharacter")
          expect((yield* stateOf(client)).snapshotRows).toEqual([])
        }),
      ),
  )

  it.live(
    "rejects query and wrong-account responses without cache mutation",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("reject"),
          })
          const client = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* client.refreshSnapshot()
          const before = yield* stateOf(client)
          const rawBefore = yield* readRaw(database)
          const durableBefore = {
            snapshot: rawBefore.snapshot,
            overlays: rawBefore.overlays,
            snapshotKnown: rawBefore.snapshotKnown,
          }

          const queryClient = yield* make({
            cache,
            fetchSnapshot: () =>
              Effect.succeed({ ...snapshotOf("alice"), _tag: "Query" }),
          })
          expect(
            yield* queryClient.refreshSnapshot().pipe(Effect.flip),
          ).toMatchObject({ _tag: "Unavailable" })
          const wrongClient = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("bob", fox)),
          })
          expect(
            yield* wrongClient.refreshSnapshot().pipe(Effect.flip),
          ).toMatchObject({ _tag: "AccountMismatch" })
          expect(yield* stateOf(wrongClient)).toMatchObject({
            rows: before.rows,
            snapshotRows: before.snapshotRows,
          })
          const rawAfter = yield* readRaw(database)
          expect({
            snapshot: rawAfter.snapshot,
            overlays: rawAfter.overlays,
            snapshotKnown: rawAfter.snapshotKnown,
          }).toEqual(durableBefore)
        }),
      ),
  )

  it.live(
    "surfaces invalid cached data without network repair or overwriting the row",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("invalid"),
          })
          const client = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* client.refreshSnapshot()
          // Corrupt the singleton row while keeping a durable peer pending
          // overlay and a non-zero counter: a failed refresh must not repair,
          // reset the counter, or clobber pending work.
          const corrupt = {
            key: "directory",
            snapshot: "not-an-array",
            snapshotKnown: true,
            overlays: [{ _tag: "pending", id: "fox", row: foxCharacter }],
            counter: "10",
            lastAppliedSnapshotTicket: 9,
          }
          yield* writeRaw(database, corrupt)

          const reopened = yield* makeTestCache({ database })
          let fetches = 0
          const invalid = yield* make({
            cache: reopened.cache,
            fetchSnapshot: () =>
              Effect.sync(() => {
                fetches += 1
                return snapshotOf("alice", fox)
              }),
          })
          expect((yield* stateOf(invalid)).error).toMatchObject({
            _tag: "CacheInvalid",
          })
          expect(
            yield* invalid.refreshSnapshot().pipe(Effect.flip),
          ).toMatchObject({ _tag: "CacheInvalid" })
          expect(fetches).toBe(0)
          expect((yield* stateOf(invalid)).error).toMatchObject({
            _tag: "CacheInvalid",
          })
          expect((yield* stateOf(invalid)).loading).toBe(false)
          // Table untouched: corrupt snapshot, counter, last-applied ticket, and
          // the peer pending overlay stay exactly as written (never 0/1).
          expect(yield* readRaw(database)).toEqual(corrupt)

          // A repeat refresh is equally inert.
          expect(
            yield* invalid.refreshSnapshot().pipe(Effect.flip),
          ).toMatchObject({ _tag: "CacheInvalid" })
          expect(fetches).toBe(0)
          expect(yield* readRaw(database)).toEqual(corrupt)
        }),
      ),
  )

  it.live(
    "preserves concurrent local edits when rejecting a mismatched actor",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache } = yield* makeTestCache({
            database: uniqueDatabase("mismatch-edit"),
          })
          const client = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* client.refreshSnapshot()
          const fetches = yield* pendingFetch()
          const delayed = yield* make({
            cache,
            fetchSnapshot: fetches.fetchSnapshot,
          })
          const refresh = yield* delayed
            .refreshSnapshot()
            .pipe(Effect.forkScoped)
          const request = yield* Queue.take(fetches.started)
          yield* delayed.applyLocalProjection(
            "fox",
            {
              _tag: "base",
              row: { ...foxCharacter, name: "Local update" },
            },
            true,
          )
          yield* Deferred.succeed(
            fetches.waiting[request]!,
            snapshotOf("bob", fox),
          )
          const result = yield* Fiber.join(refresh).pipe(Effect.flip)
          expect(result).toMatchObject({ _tag: "AccountMismatch" })
          expect((yield* stateOf(delayed)).rows[0]?.name).toBe("Local update")
          expect((yield* stateOf(delayed)).pendingIds).toEqual(["fox"])
          expect((yield* stateOf(delayed)).loading).toBe(false)
        }),
      ),
  )

  it.live("preserves cached rows on transport failure", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { cache, database } = yield* makeTestCache({
          database: uniqueDatabase("offline"),
        })
        const client = yield* make({
          cache,
          fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
        })
        yield* client.refreshSnapshot()
        const reopened = yield* makeTestCache({ database })
        const offline = yield* make({
          cache: reopened.cache,
          fetchSnapshot: () => Effect.fail("offline"),
        })
        expect(
          yield* offline.refreshSnapshot().pipe(Effect.flip),
        ).toMatchObject({ _tag: "Unavailable" })
        expect((yield* stateOf(offline)).rows).toEqual([fox])
      }),
    ),
  )

  it.live(
    "keeps edits made during an older request and clears ack only on a later snapshot",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("ack"),
          })
          const client = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* client.refreshSnapshot()

          const oldFetches = yield* pendingFetch()
          const delayed = yield* make({
            cache: (yield* makeTestCache({ database })).cache,
            fetchSnapshot: oldFetches.fetchSnapshot,
          })
          const oldRefresh = yield* delayed
            .refreshSnapshot()
            .pipe(Effect.forkScoped)
          yield* Queue.take(oldFetches.started)
          yield* delayed.applyLocalProjection(
            "fox",
            { _tag: "base", row: { ...foxCharacter, name: "Vixen" } },
            true,
          )
          yield* Deferred.succeed(
            oldFetches.waiting[0]!,
            snapshotOf("alice", fox),
          )
          yield* Fiber.join(oldRefresh)
          expect((yield* stateOf(delayed)).rows[0]?.name).toBe("Vixen")

          const beforeAck = yield* pendingFetch()
          const pendingClient = yield* make({
            cache: (yield* makeTestCache({ database })).cache,
            fetchSnapshot: beforeAck.fetchSnapshot,
          })
          yield* pendingClient.applyLocalProjection(
            "fox",
            { _tag: "base", row: { ...foxCharacter, name: "Vixen" } },
            true,
          )
          const inFlight = yield* pendingClient
            .refreshSnapshot()
            .pipe(Effect.forkScoped)
          yield* Queue.take(beforeAck.started)
          yield* pendingClient.applyLocalProjection(
            "fox",
            { _tag: "base", row: { ...foxCharacter, name: "Vixen" } },
            false,
          )
          yield* Deferred.succeed(
            beforeAck.waiting[0]!,
            snapshotOf("alice", { ...fox, name: "Server canonical" }),
          )
          yield* Fiber.join(inFlight)
          expect((yield* stateOf(pendingClient)).rows[0]?.name).toBe("Vixen")

          const afterAck = yield* pendingFetch()
          const settledClient = yield* make({
            cache: (yield* makeTestCache({ database })).cache,
            fetchSnapshot: afterAck.fetchSnapshot,
          })
          const after = yield* settledClient
            .refreshSnapshot()
            .pipe(Effect.forkScoped)
          yield* Queue.take(afterAck.started)
          yield* Deferred.succeed(
            afterAck.waiting[0]!,
            snapshotOf("alice", { ...fox, name: "Server canonical" }),
          )
          yield* Fiber.join(after)
          expect((yield* stateOf(settledClient)).rows[0]?.name).toBe(
            "Server canonical",
          )
        }),
      ),
  )

  it.live(
    "ignores older snapshots that resolve after a newer full snapshot",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("stale"),
          })
          const result = yield* make({
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* result.refreshSnapshot()
          const fetches = yield* pendingFetch()
          const reload = yield* make({
            cache: (yield* makeTestCache({ database })).cache,
            fetchSnapshot: fetches.fetchSnapshot,
          })
          const first = yield* reload.refreshSnapshot().pipe(Effect.forkScoped)
          const second = yield* reload.refreshSnapshot().pipe(Effect.forkScoped)
          yield* Queue.take(fetches.started)
          yield* Queue.take(fetches.started)
          yield* Deferred.succeed(
            fetches.waiting[1]!,
            snapshotOf("alice", { ...fox, name: "Newer" }),
          )
          yield* Fiber.join(second)
          yield* Deferred.succeed(
            fetches.waiting[0]!,
            snapshotOf("alice", { ...fox, name: "Older" }),
          )
          yield* Fiber.join(first)
          expect((yield* stateOf(reload)).rows[0]?.name).toBe("Newer")
        }),
      ),
  )

  it.live("full snapshots remove unauthorized rows and overlays", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { cache, database } = yield* makeTestCache({
          database: uniqueDatabase("prune"),
        })
        const client = yield* make({
          cache,
          fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
        })
        yield* client.refreshSnapshot()
        yield* client.applyLocalProjection(
          "fox",
          { _tag: "base", row: foxCharacter },
          true,
        )
        const reopened = yield* makeTestCache({ database })
        const removed = yield* make({
          cache: reopened.cache,
          fetchSnapshot: () => Effect.succeed(snapshotOf("alice")),
        })
        yield* removed.refreshSnapshot()
        expect((yield* stateOf(removed)).rows).toEqual([])
        expect((yield* stateOf(removed)).snapshotRows).toEqual([])
      }),
    ),
  )
})

const readRaw = (database: string) =>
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

const writeRaw = (database: string, value: unknown) =>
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
