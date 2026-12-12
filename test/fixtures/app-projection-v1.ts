import { indexedDB } from "fake-indexeddb"

/**
 * Frozen physical contract from a145fdc's AppDatabase.ts and its v1 table
 * declarations. Keep literal: this must not follow the current version tables.
 */
export const appProjectionV1Inventory = [
  {
    name: "bookmark-resource",
    keyPath: ["namespace", "characterId"],
    autoIncrement: false,
    indexes: [
      {
        name: "byNamespace",
        keyPath: "namespace",
        unique: false,
        multiEntry: false,
      },
    ],
  },
  {
    name: "projection-progress",
    keyPath: ["namespace", "entryId"],
    autoIncrement: false,
    indexes: [
      {
        name: "byNamespace",
        keyPath: "namespace",
        unique: false,
        multiEntry: false,
      },
    ],
  },
  {
    name: "projection-meta",
    keyPath: "namespace",
    autoIncrement: false,
    indexes: [],
  },
  {
    name: "character-resource",
    keyPath: ["namespace", "rowKey"],
    autoIncrement: false,
    indexes: [
      {
        name: "byNamespace",
        keyPath: "namespace",
        unique: false,
        multiEntry: false,
      },
    ],
  },
  {
    name: "directory-cache",
    keyPath: "key",
    autoIncrement: false,
    indexes: [],
  },
  {
    name: "preference-resource",
    keyPath: ["namespace", "setting"],
    autoIncrement: false,
    indexes: [
      {
        name: "byNamespace",
        keyPath: "namespace",
        unique: false,
        multiEntry: false,
      },
    ],
  },
] as const

export const appProjectionV1DirectoryCache = {
  key: "directory",
  snapshot: [],
  snapshotKnown: false,
  overlays: [],
  counter: 0,
  lastAppliedSnapshotTicket: 0,
} as const

export const appProjectionV1Metadata = {
  namespace: "historic-v1",
  schemaVersion: 7,
  revision: 12,
} as const

export const seedAppProjectionV1 = (name: string) =>
  new Promise<void>((resolve, reject) => {
    const request = indexedDB.open(name, 1)
    request.onupgradeneeded = () => {
      for (const store of appProjectionV1Inventory) {
        const keyPath =
          typeof store.keyPath === "string" ? store.keyPath : [...store.keyPath]
        const objectStore = request.result.createObjectStore(store.name, {
          keyPath,
          autoIncrement: store.autoIncrement,
        })
        for (const index of store.indexes) {
          objectStore.createIndex(index.name, index.keyPath, {
            unique: index.unique,
            multiEntry: index.multiEntry,
          })
        }
      }
    }
    request.onerror = () => reject(request.error)
    request.onsuccess = () => {
      const db = request.result
      const tx = db.transaction(
        ["directory-cache", "projection-meta"],
        "readwrite",
      )
      tx.objectStore("directory-cache").put(appProjectionV1DirectoryCache)
      tx.objectStore("projection-meta").put(appProjectionV1Metadata)
      tx.oncomplete = () => {
        db.close()
        resolve()
      }
      tx.onerror = () => reject(tx.error)
    }
  })

export const inspectAppProjection = (db: IDBDatabase) =>
  Array.from(db.objectStoreNames)
    .sort()
    .map((name) => {
      const store = db.transaction(name).objectStore(name)
      return {
        name,
        keyPath: store.keyPath,
        autoIncrement: store.autoIncrement,
        indexes: Array.from(store.indexNames)
          .sort()
          .map((indexName) => {
            const index = store.index(indexName)
            return {
              name: index.name,
              keyPath: index.keyPath,
              unique: index.unique,
              multiEntry: index.multiEntry,
            }
          }),
      }
    })
