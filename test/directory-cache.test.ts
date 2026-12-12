import { IndexedDb, IndexedDbDatabase } from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  AppProjectionSchema as AccountProjectionSchema,
  AppProjectionVersion as AccountProjectionVersion,
  accountProjectionDatabase,
} from "../src/app/AppDatabase.ts"
import { BookmarkProjectionTable } from "../src/bookmarks/BookmarkProjection.ts"
import {
  DirectoryCacheTable,
  directoryCacheView,
  directoryMembership,
  emptyDirectoryCache,
  makeDirectoryCache,
} from "../src/directory/Cache.ts"
import type {
  DirectoryRow,
  DirectorySnapshot,
} from "../src/directory/Directory.ts"
import {
  makeAccountProjection,
  makeProjectionDatabase,
} from "../src/replication/browser/AccountProjection.ts"
import {
  ProjectionControlVersion,
  ProjectionMetaTable,
  ProjectionProgressTable,
} from "../src/replication/projection/ProjectionSchema.ts"

let counter = 0
const uniqueLabel = (label: string) =>
  `bounded-c-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

const indexedDbLayer = (factory: IDBFactory) =>
  Layer.succeed(
    IndexedDb.IndexedDb,
    IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
  )

const fakeIndexedDb = indexedDbLayer(indexedDB)

interface TrackedFactory {
  readonly factory: IDBFactory
  readonly opens: Array<string>
  readonly deletes: Array<string>
}

const trackedFactory = (
  onOpen?: (database: IDBDatabase) => void,
): TrackedFactory => {
  const opens: Array<string> = []
  const deletes: Array<string> = []
  const factory: IDBFactory = {
    open(name, version) {
      opens.push(name)
      const request =
        version === undefined
          ? indexedDB.open(name)
          : indexedDB.open(name, version)
      request.addEventListener(
        "success",
        () => {
          onOpen?.(request.result)
        },
        { once: true },
      )
      return request
    },
    deleteDatabase(name) {
      deletes.push(name)
      return indexedDB.deleteDatabase(name)
    },
    cmp: (first, second) => indexedDB.cmp(first, second),
    databases: () =>
      indexedDB.databases === undefined
        ? Promise.resolve([])
        : indexedDB.databases(),
  }
  return { factory, opens, deletes }
}

const account = (label: string, userId = "alice") => ({
  serverUrl: `https://example.test/${label}`,
  userId,
})

const databaseFor = (label: string, userId = "alice") =>
  accountProjectionDatabase(account(label, userId))

const makeOwner = (
  database: string,
  indexedDb: Layer.Layer<IndexedDb.IndexedDb> = fakeIndexedDb,
) =>
  makeAccountProjection({
    database,
    schema: AccountProjectionSchema,
    indexedDb,
  })

const cacheFor = (
  database: string,
  userId = "alice",
  indexedDb: Layer.Layer<IndexedDb.IndexedDb> = fakeIndexedDb,
) =>
  Effect.map(makeOwner(database, indexedDb), (owner) =>
    makeDirectoryCache(makeProjectionDatabase(owner), { userId }),
  )

const fox: DirectoryRow = {
  id: "fox",
  name: "Fox",
  species: "red fox",
  status: "draft",
  isArchived: false,
  role: "owner",
}

const wolf: DirectoryRow = {
  id: "wolf",
  name: "Wolf",
  species: "grey wolf",
  status: "active",
  isArchived: false,
  role: "editor",
}

const characterOf = (row: DirectoryRow) => ({
  id: row.id,
  name: row.name,
  species: row.species,
  status: row.status,
  isArchived: row.isArchived,
})

const snapshot = (
  userId: string,
  ...rows: ReadonlyArray<DirectoryRow>
): DirectorySnapshot => ({ _tag: "Snapshot", userId, rows })

describe("directory cache repository", () => {
  it.live(
    "a fresh load is empty and unknown; typed rows and overlays survive reopen",
    () =>
      Effect.gen(function* () {
        const database = databaseFor(uniqueLabel("reopen"))
        yield* Effect.scoped(
          Effect.gen(function* () {
            const owner = yield* makeOwner(database)
            const cache = makeDirectoryCache(makeProjectionDatabase(owner), {
              userId: "alice",
            })
            const fresh = yield* cache.load
            expect(fresh).toEqual(emptyDirectoryCache)
            expect(directoryCacheView(fresh)).toEqual({
              snapshotRows: [],
              rows: [],
              pendingIds: [],
              snapshotKnown: false,
            })
            expect(
              directoryMembership(directoryCacheView(fresh), "fox"),
            ).toEqual({
              _tag: "Unknown",
            })

            const stores = yield* owner.use((handle) =>
              handle.qb.use((db) => ({
                stores: [...db.objectStoreNames],
                version: db.version,
                indexes: [
                  ...db
                    .transaction(DirectoryCacheTable.tableName, "readonly")
                    .objectStore(DirectoryCacheTable.tableName).indexNames,
                ],
              })),
            )
            expect(stores.version).toBe(2)
            expect(stores.stores).toContain(DirectoryCacheTable.tableName)
            expect(stores.indexes).toEqual([])

            const request = yield* cache.beginSnapshot
            expect(request.ticket).toBe(1)
            expect([...request.awaiting]).toEqual([])
            const applied = yield* cache.commitSnapshot(
              request,
              snapshot("alice", fox),
            )
            expect(applied.snapshotKnown).toBe(true)
            expect(applied.lastAppliedSnapshotTicket).toBe(1)

            const pending = yield* cache.recordLocalProjection(
              "fox",
              {
                _tag: "base",
                row: { ...characterOf(fox), name: "Vixen" },
              },
              true,
            )
            expect(directoryCacheView(pending)).toEqual({
              snapshotRows: [fox],
              rows: [{ ...fox, name: "Vixen", role: "owner" }],
              pendingIds: ["fox"],
              snapshotKnown: true,
            })
          }),
        )

        yield* Effect.scoped(
          Effect.gen(function* () {
            const cache = yield* cacheFor(database)
            const loaded = yield* cache.load
            expect(loaded).toEqual({
              key: "directory",
              snapshot: [fox],
              snapshotKnown: true,
              overlays: [
                {
                  _tag: "pending",
                  id: "fox",
                  row: { ...characterOf(fox), name: "Vixen" },
                },
              ],
              counter: 1,
              lastAppliedSnapshotTicket: 1,
            })
            expect(
              directoryMembership(directoryCacheView(loaded), "fox"),
            ).toEqual({
              _tag: "Member",
              role: "owner",
            })
          }),
        )
      }),
  )

  it.live("an authoritative empty snapshot is revoked, not unknown", () =>
    Effect.gen(function* () {
      const database = databaseFor(uniqueLabel("empty"))
      const applied = yield* Effect.scoped(
        Effect.gen(function* () {
          const cache = yield* cacheFor(database)
          const fresh = yield* cache.load
          expect(directoryMembership(directoryCacheView(fresh), "fox")).toEqual(
            {
              _tag: "Unknown",
            },
          )
          const request = yield* cache.beginSnapshot
          const applied = yield* cache.commitSnapshot(
            request,
            snapshot("alice"),
          )
          expect(applied.snapshotKnown).toBe(true)
          expect(
            directoryMembership(directoryCacheView(applied), "fox"),
          ).toEqual({
            _tag: "Revoked",
          })
          expect(directoryCacheView(applied).rows).toEqual([])
          return applied
        }),
      )
      expect(applied).toMatchObject({ snapshot: [], snapshotKnown: true })

      yield* Effect.scoped(
        Effect.gen(function* () {
          const cache = yield* cacheFor(database)
          const reloaded = yield* cache.load
          expect(
            directoryMembership(directoryCacheView(reloaded), "fox"),
          ).toEqual({
            _tag: "Revoked",
          })
        }),
      )
    }),
  )

  it.live("account and server partitions never share cached rows", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const label = uniqueLabel("partition")
        const alice = accountProjectionDatabase(account(label, "alice"))
        const bob = accountProjectionDatabase(account(label, "bob"))
        const otherServer = accountProjectionDatabase({
          serverUrl: `https://other.test/${label}`,
          userId: "alice",
        })
        expect(new Set([alice, bob, otherServer]).size).toBe(3)

        const aliceCache = yield* cacheFor(alice)
        const request = yield* aliceCache.beginSnapshot
        yield* aliceCache.commitSnapshot(request, snapshot("alice", fox))

        expect((yield* (yield* cacheFor(bob)).load).snapshot).toEqual([])
        expect((yield* (yield* cacheFor(otherServer)).load).snapshot).toEqual(
          [],
        )
        expect((yield* aliceCache.load).snapshot).toEqual([fox])
      }),
    ),
  )

  it.live("native payload keeps canonical roles and dates typed", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const database = databaseFor(uniqueLabel("payload"))
        const owner = yield* makeOwner(database)
        const cache = makeDirectoryCache(makeProjectionDatabase(owner), {
          userId: "alice",
        })
        const request = yield* cache.beginSnapshot
        yield* cache.commitSnapshot(request, snapshot("alice", fox))
        yield* owner.use((handle) =>
          handle.qb.from(BookmarkProjectionTable.tableName).upsert({
            namespace: "bookmarks",
            characterId: "fox",
            createdAt: new Date(123),
          }),
        )

        const loaded = yield* cache.load
        expect(loaded.snapshot[0]?.role).toBe("owner")
        const bookmarks = yield* owner.use((handle) =>
          handle.qb
            .from(BookmarkProjectionTable.tableName)
            .select("byNamespace")
            .equals("bookmarks"),
        )
        expect(bookmarks[0]?.createdAt).toBeInstanceOf(Date)
        expect(bookmarks[0]?.createdAt.getTime()).toBe(123)
      }),
    ),
  )

  it.live(
    "pending -> awaiting canonical -> settled follows the request token rules",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const cache = yield* cacheFor(databaseFor(uniqueLabel("revision")))
          const initial = yield* cache.beginSnapshot
          yield* cache.commitSnapshot(initial, snapshot("alice", fox))

          const pending = yield* cache.recordLocalProjection(
            "fox",
            { _tag: "base", row: { ...characterOf(fox), name: "Vixen" } },
            true,
          )
          expect(pending.overlays).toEqual([
            {
              _tag: "pending",
              id: "fox",
              row: { ...characterOf(fox), name: "Vixen" },
            },
          ])

          const awaited = yield* cache.recordLocalProjection(
            "fox",
            { _tag: "base", row: { ...characterOf(fox), name: "Ignored" } },
            false,
          )
          expect(awaited.overlays).toEqual([
            {
              _tag: "awaitingCanonical",
              id: "fox",
              row: { ...characterOf(fox), name: "Vixen" },
              token: 2,
            },
          ])
          expect(awaited.counter).toBe(2)

          const repeated = yield* cache.recordLocalProjection(
            "fox",
            {
              _tag: "base",
              row: { ...characterOf(fox), name: "Still ignored" },
            },
            false,
          )
          expect(repeated).toEqual(awaited)

          const request = yield* cache.beginSnapshot
          expect([...request.awaiting]).toEqual([["fox", 2]])
          const canonical = snapshot("alice", {
            ...fox,
            name: "Server canonical",
          })
          const settled = yield* cache.commitSnapshot(request, canonical)
          expect(settled.overlays).toEqual([])
          expect(directoryCacheView(settled).rows).toEqual([canonical.rows[0]])
          expect(settled.counter).toBe(3)

          const local = yield* cache.recordLocalProjection(
            "fox",
            { _tag: "base", row: { ...characterOf(fox), name: "Settled" } },
            false,
          )
          expect(local.overlays).toEqual([
            {
              _tag: "settled",
              id: "fox",
              row: { ...characterOf(fox), name: "Settled" },
            },
          ])
          // A settled overlay is stored but not displayed; the snapshot wins.
          expect(directoryCacheView(local).rows).toEqual([canonical.rows[0]])
          expect(directoryCacheView(local).pendingIds).toEqual([])
        }),
      ),
  )

  it.live("local removals are tombstones for members only", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cache = yield* cacheFor(databaseFor(uniqueLabel("tombstone")))
        const initial = yield* cache.beginSnapshot
        yield* cache.commitSnapshot(initial, snapshot("alice", fox))

        const pending = yield* cache.recordLocalProjection(
          "fox",
          { _tag: "removed" },
          true,
        )
        expect(directoryCacheView(pending)).toMatchObject({
          rows: [],
          pendingIds: ["fox"],
        })
        expect(pending.overlays).toEqual([
          { _tag: "pending", id: "fox", row: null },
        ])

        const awaited = yield* cache.recordLocalProjection(
          "fox",
          { _tag: "removed" },
          false,
        )
        expect(awaited.overlays).toEqual([
          { _tag: "awaitingCanonical", id: "fox", row: null, token: 2 },
        ])
        expect(directoryCacheView(awaited).rows).toEqual([])

        const request = yield* cache.beginSnapshot
        const canonical = snapshot("alice", { ...fox, name: "Canonical" })
        const settled = yield* cache.commitSnapshot(request, canonical)
        expect(settled.overlays).toEqual([])
        expect(directoryCacheView(settled).rows).toEqual([canonical.rows[0]])

        const settledTombstone = yield* cache.recordLocalProjection(
          "fox",
          { _tag: "removed" },
          false,
        )
        expect(settledTombstone.overlays).toEqual([
          { _tag: "settled", id: "fox", row: null },
        ])
        expect(directoryCacheView(settledTombstone).rows).toEqual([
          canonical.rows[0],
        ])

        const before = yield* cache.load
        const unknown = yield* cache
          .recordLocalProjection(
            "wolf",
            { _tag: "base", row: characterOf(wolf) },
            true,
          )
          .pipe(Effect.flip)
        expect(unknown).toEqual({
          _tag: "UnknownCharacter",
          characterId: "wolf",
        })
        const after = yield* cache.load
        expect(after).toEqual(before)
      }),
    ),
  )

  it.live("patch-only presence composes over the snapshot seed", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cache = yield* cacheFor(databaseFor(uniqueLabel("patch")))
        const initial = yield* cache.beginSnapshot
        yield* cache.commitSnapshot(initial, snapshot("alice", fox))

        const patched = yield* cache.recordLocalProjection(
          "fox",
          { _tag: "patched", fields: { name: "Vixen" } },
          true,
        )
        expect(patched.overlays).toEqual([
          {
            _tag: "pending",
            id: "fox",
            row: {
              id: "fox",
              name: "Vixen",
              species: "red fox",
              status: "draft",
              isArchived: false,
            },
          },
        ])
        expect(directoryCacheView(patched).rows).toEqual([
          { ...fox, name: "Vixen", role: "owner" },
        ])

        // A removal presence stays a tombstone even when the snapshot exists.
        const removed = yield* cache.recordLocalProjection(
          "fox",
          { _tag: "removed" },
          true,
        )
        expect(removed.overlays).toEqual([
          { _tag: "pending", id: "fox", row: null },
        ])
        expect(directoryCacheView(removed).rows).toEqual([])
      }),
    ),
  )

  it.live(
    "a full snapshot prunes unauthorized overlays but keeps pending ones",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const cache = yield* cacheFor(databaseFor(uniqueLabel("prune")))
          const initial = yield* cache.beginSnapshot
          yield* cache.commitSnapshot(initial, snapshot("alice", fox, wolf))
          yield* cache.recordLocalProjection(
            "fox",
            { _tag: "base", row: { ...characterOf(fox), name: "Fox local" } },
            true,
          )
          yield* cache.recordLocalProjection(
            "wolf",
            { _tag: "base", row: { ...characterOf(wolf), name: "Wolf local" } },
            true,
          )

          const request = yield* cache.beginSnapshot
          const narrowed = yield* cache.commitSnapshot(
            request,
            snapshot("alice", fox),
          )
          expect(narrowed.snapshot.map((row) => row.id)).toEqual(["fox"])
          expect(narrowed.overlays).toEqual([
            {
              _tag: "pending",
              id: "fox",
              row: { ...characterOf(fox), name: "Fox local" },
            },
          ])
          expect(directoryCacheView(narrowed).pendingIds).toEqual(["fox"])
          expect(
            directoryMembership(directoryCacheView(narrowed), "wolf"),
          ).toEqual({
            _tag: "Revoked",
          })
        }),
      ),
  )

  it.live("a wrong-account snapshot is rejected before any write", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cache = yield* cacheFor(databaseFor(uniqueLabel("mismatch")))
        const request = yield* cache.beginSnapshot
        yield* cache.commitSnapshot(request, snapshot("alice", fox))

        const before = yield* cache.load
        const nextRequest = yield* cache.beginSnapshot
        const beforeCommit = yield* cache.load
        const mismatch = yield* cache
          .commitSnapshot(nextRequest, snapshot("bob", wolf))
          .pipe(Effect.flip)
        expect(mismatch).toEqual({ _tag: "AccountMismatch" })
        // The mismatched commit writes nothing; only the begin ticket moved.
        const unchanged = yield* cache.load
        expect(unchanged).toEqual(beforeCommit)
        expect(beforeCommit.counter).toBe(before.counter + 1)
        expect(before.snapshot).toEqual([fox])
        expect(before.lastAppliedSnapshotTicket).toBe(request.ticket)
      }),
    ),
  )

  it.live(
    "two repositories keep peer pending rows and reject stale or newer-token snapshots",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const database = databaseFor(uniqueLabel("two"))
          const first = yield* cacheFor(database)
          yield* first.beginSnapshot.pipe(
            Effect.flatMap((request) =>
              first.commitSnapshot(request, snapshot("alice", fox)),
            ),
          )
          const second = yield* cacheFor(database)

          const older = yield* first.beginSnapshot
          const newer = yield* second.beginSnapshot
          const applied = yield* second.commitSnapshot(
            newer,
            snapshot("alice", { ...fox, name: "Newer" }),
          )
          expect(directoryCacheView(applied).rows[0]?.name).toBe("Newer")
          const stale = yield* first.commitSnapshot(
            older,
            snapshot("alice", { ...fox, name: "Older" }),
          )
          expect(stale.snapshot[0]?.name).toBe("Newer")
          expect(stale.lastAppliedSnapshotTicket).toBe(newer.ticket)

          const interleaved = yield* first.beginSnapshot
          yield* second.recordLocalProjection(
            "fox",
            { _tag: "base", row: { ...characterOf(fox), name: "Peer" } },
            true,
          )
          const kept = yield* first.commitSnapshot(
            interleaved,
            snapshot("alice", { ...fox, name: "Newer" }),
          )
          expect(directoryCacheView(kept).rows[0]?.name).toBe("Peer")
          expect(directoryCacheView(kept).pendingIds).toEqual(["fox"])

          const beforeAck = yield* first.beginSnapshot
          const awaiting = yield* first.recordLocalProjection(
            "fox",
            { _tag: "base", row: { ...characterOf(fox), name: "Peer" } },
            false,
          )
          expect(awaiting.overlays[0]?._tag).toBe("awaitingCanonical")
          const token = awaiting.counter
          const notCleared = yield* second.commitSnapshot(
            beforeAck,
            snapshot("alice", { ...fox, name: "Canonical" }),
          )
          expect(notCleared.overlays).toEqual([
            {
              _tag: "awaitingCanonical",
              id: "fox",
              row: { ...characterOf(fox), name: "Peer" },
              token,
            },
          ])
          expect(directoryCacheView(notCleared).rows[0]?.name).toBe("Peer")

          const afterAck = yield* first.beginSnapshot
          expect([...afterAck.awaiting]).toEqual([["fox", token]])
          const settled = yield* second.commitSnapshot(
            afterAck,
            snapshot("alice", { ...fox, name: "Canonical" }),
          )
          expect(settled.overlays).toEqual([])
          expect(directoryCacheView(settled).rows[0]?.name).toBe("Canonical")
          expect((yield* first.load).snapshot[0]?.name).toBe("Canonical")
          expect((yield* second.load).lastAppliedSnapshotTicket).toBe(
            afterAck.ticket,
          )
        }),
      ),
  )

  it.live(
    "a failed write leaves the durable model old and the error visible",
    () =>
      Effect.gen(function* () {
        const database = databaseFor(uniqueLabel("write-failure"))
        yield* Effect.scoped(
          Effect.gen(function* () {
            const cache = yield* cacheFor(database)
            const request = yield* cache.beginSnapshot
            yield* cache.commitSnapshot(request, snapshot("alice", fox))
            yield* cache.recordLocalProjection(
              "fox",
              { _tag: "base", row: { ...characterOf(fox), name: "Vixen" } },
              true,
            )
          }),
        )

        const abortingWrites: TrackedFactory = trackedFactory((connection) => {
          const transaction = connection.transaction.bind(connection)
          connection.transaction = ((stores, mode, options) => {
            const result = transaction(stores, mode, options)
            const names = Array.isArray(stores) ? stores : [stores]
            if (
              mode !== "readwrite" ||
              !names.includes(DirectoryCacheTable.tableName)
            )
              return result
            const objectStore = result.objectStore.bind(result)
            result.objectStore = ((name: string) => {
              const store = objectStore(name)
              if (name !== DirectoryCacheTable.tableName) return store
              return new Proxy(store, {
                get(target, property) {
                  if (property === "put")
                    return (value: unknown) => {
                      const request = target.put(value)
                      result.abort()
                      return request
                    }
                  const value = Reflect.get(target, property)
                  return typeof value === "function"
                    ? value.bind(target)
                    : value
                },
              })
            }) as typeof result.objectStore
            return result
          }) as typeof connection.transaction
        })

        yield* Effect.scoped(
          Effect.gen(function* () {
            const cache = yield* cacheFor(
              database,
              "alice",
              indexedDbLayer(abortingWrites.factory),
            )
            const exit = yield* cache
              .recordLocalProjection(
                "fox",
                { _tag: "base", row: { ...characterOf(fox), name: "Lost" } },
                true,
              )
              .pipe(Effect.exit)
            expect(Exit.isFailure(exit)).toBe(true)
            if (Exit.isFailure(exit)) {
              const error = Cause.findErrorOption(exit.cause)
              expect(error._tag).toBe("Some")
              if (error._tag === "Some")
                expect((error.value as { readonly _tag?: string })._tag).toBe(
                  "CacheUnavailable",
                )
            }
            const loaded = yield* cache.load
            expect(loaded.snapshot).toEqual([fox])
            expect(loaded.overlays).toEqual([
              {
                _tag: "pending",
                id: "fox",
                row: { ...characterOf(fox), name: "Vixen" },
              },
            ])
          }),
        )

        yield* Effect.scoped(
          Effect.gen(function* () {
            const cache = yield* cacheFor(database)
            expect((yield* cache.load).overlays[0]).toMatchObject({
              _tag: "pending",
              row: { name: "Vixen" },
            })
          }),
        )
        expect(abortingWrites.deletes).toEqual([])
      }),
  )

  it.live(
    "a decode failure is visible and leaves the cached row in place",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const database = databaseFor(uniqueLabel("decode"))
          const owner = yield* makeOwner(database)
          const cache = makeDirectoryCache(makeProjectionDatabase(owner), {
            userId: "alice",
          })
          yield* owner.acquire

          yield* owner.use(() =>
            Effect.callback<void, never>((resume) => {
              const request = indexedDB.open(database)
              request.onerror = () => resume(Effect.die(request.error))
              request.onsuccess = () => {
                const connection = request.result
                const transaction = connection.transaction(
                  DirectoryCacheTable.tableName,
                  "readwrite",
                )
                transaction.objectStore(DirectoryCacheTable.tableName).put({
                  key: "directory",
                  snapshot: "not-an-array",
                  snapshotKnown: true,
                  overlays: [],
                  counter: 0,
                  lastAppliedSnapshotTicket: 0,
                })
                transaction.oncomplete = () => {
                  connection.close()
                  resume(Effect.void)
                }
                transaction.onerror = () => {
                  connection.close()
                  resume(Effect.die(transaction.error))
                }
              }
            }),
          )

          const firstFailure = yield* cache.load.pipe(Effect.flip)
          expect(firstFailure).toMatchObject({ _tag: "CacheInvalid" })
          // Never emptied, deleted, or rebuilt automatically.
          const secondFailure = yield* cache.load.pipe(Effect.flip)
          expect(secondFailure).toMatchObject({ _tag: "CacheInvalid" })
        }),
      ),
  )

  it.live("record and load open only the account projection database", () =>
    Effect.gen(function* () {
      const database = databaseFor(uniqueLabel("opens"))
      const tracked = trackedFactory()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const cache = yield* cacheFor(
            database,
            "alice",
            indexedDbLayer(tracked.factory),
          )
          yield* cache.load
          const request = yield* cache.beginSnapshot
          yield* cache.commitSnapshot(request, snapshot("alice", fox))
          yield* cache.recordLocalProjection(
            "fox",
            { _tag: "patched", fields: { name: "Vixen" } },
            true,
          )
          yield* cache.load
        }),
      )
      expect(tracked.opens).toEqual([database])
      expect(tracked.deletes).toEqual([])
      expect(AccountProjectionVersion.tables.has("directory-cache")).toBe(true)
    }),
  )

  it.live("empty known rows expose no membership grant from a local row", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const cache = yield* cacheFor(databaseFor(uniqueLabel("no-grant")))
        const request = yield* cache.beginSnapshot
        const applied = yield* cache.commitSnapshot(request, snapshot("alice"))
        expect(directoryMembership(directoryCacheView(applied), "fox")).toEqual(
          {
            _tag: "Revoked",
          },
        )
        const unknown = yield* cache
          .recordLocalProjection(
            "fox",
            { _tag: "base", row: characterOf(fox) },
            true,
          )
          .pipe(Effect.flip)
        expect(unknown).toEqual({
          _tag: "UnknownCharacter",
          characterId: "fox",
        })
      }),
    ),
  )

  it("reuses the directory cache table name and fixed singleton key", () => {
    expect(DirectoryCacheTable.tableName).toBe("directory-cache")
    expect(DirectoryCacheTable.keyPath).toBe("key")
    expect(emptyDirectoryCache.snapshotKnown).toBe(false)
    expect(emptyDirectoryCache.counter).toBe(0)
  })
})

describe("checked directory cache access", () => {
  it.effect(
    "reports a database without the cache table as a visible CacheUnavailable",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const ControlOnlySchema = IndexedDbDatabase.make(
            ProjectionControlVersion,
            (api) =>
              Effect.gen(function* () {
                yield* api.createObjectStore(ProjectionMetaTable.tableName)
                yield* api.createObjectStore(ProjectionProgressTable.tableName)
                yield* api.createIndex(
                  ProjectionProgressTable.tableName,
                  "byNamespace",
                )
              }),
          )
          const owner = yield* makeAccountProjection({
            database: uniqueLabel("missing-cache"),
            schema: ControlOnlySchema,
            indexedDb: fakeIndexedDb,
          })
          const cache = makeDirectoryCache(makeProjectionDatabase(owner), {
            userId: "alice",
          })
          const error = yield* cache.load.pipe(Effect.flip)
          expect(error._tag).toBe("CacheUnavailable")
          if (error._tag === "CacheUnavailable")
            expect(error.cause).toMatchObject({
              _tag: "ProjectionDatabaseMismatch",
              table: DirectoryCacheTable.tableName,
              reason: "missing-table",
            })
        }),
      ),
  )
})
