import { expect, type Page } from "@playwright/test"

/** Remove one materialized resource's metadata while preserving its rows and progress. */
export const removeProjectionMetadata = async (
  page: Page,
  namespace: string,
) => {
  const inspect = () =>
    page.evaluate(async (namespace) => {
      const name = (await indexedDB.databases()).find((db) =>
        db.name?.includes(":account-projection"),
      )?.name
      if (!name) return false
      const db = await new Promise<IDBDatabase>((resolve, reject) => {
        const request = indexedDB.open(name)
        request.onsuccess = () => resolve(request.result)
        request.onerror = () => reject(request.error)
      })
      try {
        const tx = db.transaction(
          ["projection-meta", "projection-progress"],
          "readonly",
        )
        const meta = tx.objectStore("projection-meta").get(namespace)
        const progress = tx
          .objectStore("projection-progress")
          .index("byNamespace")
          .count(namespace)
        return await new Promise<boolean>((resolve, reject) => {
          tx.oncomplete = () =>
            resolve(meta.result !== undefined && progress.result > 0)
          tx.onerror = () => reject(tx.error)
          tx.onabort = () => reject(tx.error)
        })
      } finally {
        db.close()
      }
    }, namespace)
  await expect.poll(inspect).toBe(true)
  await page.evaluate(async (namespace) => {
    const name = (await indexedDB.databases()).find((db) =>
      db.name?.includes(":account-projection"),
    )?.name
    if (!name) throw new Error("account projection missing")
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction("projection-meta", "readwrite")
        const store = tx.objectStore("projection-meta")
        const read = store.get(namespace)
        read.onsuccess = () => {
          if (read.result === undefined) {
            tx.abort()
            return
          }
          store.delete(namespace)
        }
        tx.oncomplete = () => resolve()
        tx.onerror = () => reject(tx.error)
        tx.onabort = () =>
          reject(tx.error ?? new Error("projection metadata missing"))
      })
    } finally {
      db.close()
    }
  }, namespace)
}
