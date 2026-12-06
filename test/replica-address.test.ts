import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import { IDBKeyRange, indexedDB as fakeIndexedDb } from "fake-indexeddb"
import { describe, expect, it, vi } from "vitest"
import { resolveReplicaAddress } from "../src/replication/ReplicaPlatform.ts"
import * as BrowserPlatform from "../src/sync/BrowserPlatform.ts"

const storage = () => {
  const values = new Map<string, string>()
  const removed: Array<string> = []
  const service = KeyValueStore.makeStringOnly({
    get: (key) => Effect.succeed(values.get(key)),
    set: (key, value) => Effect.sync(() => void values.set(key, value)),
    remove: (key) =>
      Effect.sync(() => {
        removed.push(key)
        values.delete(key)
      }),
    clear: Effect.sync(() => values.clear()),
    size: Effect.sync(() => values.size),
    keys: Effect.sync(() => [...values.keys()]),
  })
  return { values, removed, service }
}

const browserStorage = (localStorage: ReturnType<typeof storage>): Storage => ({
  get length() {
    return localStorage.values.size
  },
  clear: () => localStorage.values.clear(),
  getItem: (key) => localStorage.values.get(key) ?? null,
  key: (index) => [...localStorage.values.keys()][index] ?? null,
  removeItem: (key) => void localStorage.values.delete(key),
  setItem: (key, value) => void localStorage.values.set(key, value),
})

/** Deletion request that fires `onsuccess`/`onblocked` when the handler is set. */
const deleteRequest = (event: "success" | "blocked") => {
  const request = {} as IDBOpenDBRequest
  Object.defineProperties(request, {
    [`on${event}`]: {
      set: (handler: ((event: Event) => void) | null) => {
        handler?.(new Event(event))
      },
    },
  })
  return request
}

describe("replica local addresses", () => {
  it("isolates equal resource databases by server and account", () => {
    const logicalDatabase = "character-journal:fox"
    const alicePrimary = resolveReplicaAddress(logicalDatabase, {
      serverUrl: "https://primary.test",
      userId: "alice",
    })
    const aliceSecondary = resolveReplicaAddress(logicalDatabase, {
      serverUrl: "https://secondary.test",
      userId: "alice",
    })
    const bobPrimary = resolveReplicaAddress(logicalDatabase, {
      serverUrl: "https://primary.test",
      userId: "bob",
    })

    expect(
      new Set([
        alicePrimary.database,
        aliceSecondary.database,
        bobPrimary.database,
      ]).size,
    ).toBe(3)
    expect(
      new Set([
        alicePrimary.remoteIdKey,
        aliceSecondary.remoteIdKey,
        bobPrimary.remoteIdKey,
      ]).size,
    ).toBe(3)
    expect(
      new Set([
        alicePrimary.offlineKey,
        aliceSecondary.offlineKey,
        bobPrimary.offlineKey,
      ]).size,
    ).toBe(3)
    expect(
      new Set([
        alicePrimary.discardKey,
        aliceSecondary.discardKey,
        bobPrimary.discardKey,
      ]).size,
    ).toBe(3)
  })

  it("discards only the active account's physical journal and metadata", async () => {
    const target = resolveReplicaAddress("character-journal:fox", {
      serverUrl: "https://primary.test",
      userId: "alice",
    })
    const other = resolveReplicaAddress("character-journal:fox", {
      serverUrl: "https://primary.test",
      userId: "bob",
    })
    const otherServer = resolveReplicaAddress("character-journal:fox", {
      serverUrl: "https://secondary.test",
      userId: "alice",
    })
    const localStorage = storage()
    vi.stubGlobal("localStorage", browserStorage(localStorage))
    localStorage.values.set(target.remoteIdKey, "target-remote-id")
    localStorage.values.set(other.discardKey, "1")
    localStorage.values.set(other.remoteIdKey, "other-remote-id")
    localStorage.values.set(otherServer.discardKey, "1")
    localStorage.values.set(otherServer.remoteIdKey, "other-server-remote-id")
    const deleted: Array<string> = []
    vi.stubGlobal("indexedDB", {
      deleteDatabase: (database: string) => {
        deleted.push(database)
        return deleteRequest("success")
      },
    })

    try {
      await Effect.runPromise(BrowserPlatform.scheduleDiscard(target))
      expect(localStorage.values.get(target.discardKey)).toBe("1")
      await Effect.runPromise(
        BrowserPlatform.discardIfScheduled(
          target.database,
          localStorage.service,
        ),
      )
      expect(deleted).toEqual([target.database])
      // The marker's absence is the reset completion proof: the remote
      // checkpoint goes first and the marker is removed last.
      expect(localStorage.removed).toEqual([
        target.remoteIdKey,
        target.discardKey,
      ])
      expect(localStorage.values.has(target.discardKey)).toBe(false)
      expect(localStorage.values.has(target.remoteIdKey)).toBe(false)
      expect(localStorage.values.get(other.discardKey)).toBe("1")
      expect(localStorage.values.get(other.remoteIdKey)).toBe("other-remote-id")
      expect(localStorage.values.get(otherServer.discardKey)).toBe("1")
      expect(localStorage.values.get(otherServer.remoteIdKey)).toBe(
        "other-server-remote-id",
      )
    } finally {
      vi.unstubAllGlobals()
    }
  })

  it("keeps the marker and checkpoint when the journal delete fails", async () => {
    const target = resolveReplicaAddress("character-journal:fox", {
      serverUrl: "https://primary.test",
      userId: "alice",
    })
    const localStorage = storage()
    localStorage.values.set(target.discardKey, "1")
    localStorage.values.set(target.remoteIdKey, "remote-id")
    vi.stubGlobal("localStorage", browserStorage(localStorage))
    vi.stubGlobal("indexedDB", {
      deleteDatabase: () => deleteRequest("blocked"),
    })

    try {
      await expect(
        Effect.runPromise(
          BrowserPlatform.discardIfScheduled(
            target.database,
            localStorage.service,
          ),
        ),
      ).rejects.toThrow(/open elsewhere/)
      // A blocked/failed delete retains the pending intent and checkpoint.
      expect(localStorage.removed).toEqual([])
      expect(localStorage.values.get(target.discardKey)).toBe("1")
      expect(localStorage.values.get(target.remoteIdKey)).toBe("remote-id")
    } finally {
      vi.unstubAllGlobals()
    }
  })

  it("the read-only projection journal never consumes the marker", async () => {
    const target = resolveReplicaAddress("character-journal:fox", {
      serverUrl: "https://primary.test",
      userId: "alice",
    })
    const localStorage = storage()
    localStorage.values.set(target.discardKey, "1")
    localStorage.values.set(target.remoteIdKey, "keep")
    vi.stubGlobal("localStorage", browserStorage(localStorage))
    const deleted: Array<string> = []
    vi.stubGlobal(
      "indexedDB",
      new Proxy(fakeIndexedDb, {
        get: (value, property, receiver) => {
          if (property === "deleteDatabase") {
            return (database: string) => {
              deleted.push(database)
              throw new Error("read-only projection journal deleted a database")
            }
          }
          return Reflect.get(value, property, receiver)
        },
      }),
    )
    vi.stubGlobal("IDBKeyRange", IDBKeyRange)

    try {
      await Effect.runPromise(
        Effect.scoped(
          Layer.build(BrowserPlatform.localProjection.journal(target.database)),
        ),
      )
      expect(deleted).toEqual([])
      expect(localStorage.values.get(target.discardKey)).toBe("1")
      expect(localStorage.values.get(target.remoteIdKey)).toBe("keep")
    } finally {
      vi.unstubAllGlobals()
    }
  })
})
