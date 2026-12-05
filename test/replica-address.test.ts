import * as Effect from "effect/Effect"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import { describe, expect, it, vi } from "vitest"
import { resolveReplicaAddress } from "../src/replication/ReplicaPlatform.ts"
import * as BrowserPlatform from "../src/sync/BrowserPlatform.ts"

const storage = () => {
  const values = new Map<string, string>()
  const service = KeyValueStore.makeStringOnly({
    get: (key) => Effect.succeed(values.get(key)),
    set: (key, value) => Effect.sync(() => void values.set(key, value)),
    remove: (key) => Effect.sync(() => void values.delete(key)),
    clear: Effect.sync(() => values.clear()),
    size: Effect.sync(() => values.size),
    keys: Effect.sync(() => [...values.keys()]),
  })
  return { values, service }
}

describe("replica local addresses", () => {
  it("reports blocked journal discard with a tagged failure", async () => {
    const address = resolveReplicaAddress("character-journal:fox", {
      serverUrl: "https://primary.test",
      userId: "alice",
    })
    const localStorage = storage()
    localStorage.values.set(address.discardKey, "1")
    vi.stubGlobal("indexedDB", {
      deleteDatabase: () => {
        const request = {} as IDBOpenDBRequest
        Object.defineProperty(request, "onblocked", {
          set: (handler: ((event: Event) => void) | null) => {
            handler?.(new Event("blocked"))
          },
        })
        return request
      },
    })

    try {
      await expect(
        Effect.runPromise(
          BrowserPlatform.discardIfScheduled(
            address.database,
            localStorage.service,
          ),
        ),
      ).rejects.toBeInstanceOf(BrowserPlatform.ReplicaJournalDiscardFailed)
    } finally {
      vi.unstubAllGlobals()
    }
  })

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
    const browserStorage: Storage = {
      get length() {
        return localStorage.values.size
      },
      clear: () => localStorage.values.clear(),
      getItem: (key) => localStorage.values.get(key) ?? null,
      key: (index) => [...localStorage.values.keys()][index] ?? null,
      removeItem: (key) => localStorage.values.delete(key),
      setItem: (key, value) => localStorage.values.set(key, value),
    }
    vi.stubGlobal("localStorage", browserStorage)
    localStorage.values.set(target.remoteIdKey, "target-remote-id")
    localStorage.values.set(other.discardKey, "1")
    localStorage.values.set(other.remoteIdKey, "other-remote-id")
    localStorage.values.set(otherServer.discardKey, "1")
    localStorage.values.set(otherServer.remoteIdKey, "other-server-remote-id")
    const deleted: Array<string> = []
    vi.stubGlobal("indexedDB", {
      deleteDatabase: (database: string) => {
        deleted.push(database)
        const request = {} as IDBOpenDBRequest
        Object.defineProperties(request, {
          onsuccess: {
            set: (handler: ((event: Event) => void) | null) => {
              handler?.(new Event("success"))
            },
          },
        })
        return request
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
})
