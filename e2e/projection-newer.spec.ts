import { expect, openAs, test } from "./fixtures.ts"

for (const resource of ["bookmarks", "character", "preferences"] as const) {
  test(`newer ${resource} projection requires compatible code, not rebuild`, async ({
    browser,
    server,
  }) => {
    const page = await openAs(browser, server, "alice")
    if (resource === "bookmarks") {
      await page
        .getByRole("button", { name: "Bookmark character", exact: true })
        .click()
      await expect(
        page
          .getByRole("region", { name: "Saved references" })
          .getByRole("button", { name: "Fox", exact: true }),
      ).toBeVisible()
    } else if (resource === "preferences") {
      await page.getByTestId("preference-showMatureContent").click()
      await expect(page.getByTestId("preferences-save-status")).toContainText(
        "Saved on this device",
      )
    } else {
      await expect(page.getByTestId("name")).toHaveValue("Fox")
    }

    const namespace =
      resource === "character" ? "character:fox" : `${resource}:alice`
    const writeNewer = () =>
      page.evaluate(async (namespace) => {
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
          return await new Promise<boolean>((resolve, reject) => {
            const tx = db.transaction("projection-meta", "readwrite")
            const store = tx.objectStore("projection-meta")
            const read = store.get(namespace)
            let found = false
            read.onsuccess = () => {
              if (read.result) {
                found = true
                store.put({ ...read.result, schemaVersion: 999 })
              }
            }
            tx.oncomplete = () => resolve(found)
            tx.onerror = () => reject(tx.error)
            tx.onabort = () => reject(tx.error)
          })
        } finally {
          db.close()
        }
      }, namespace)
    await expect.poll(writeNewer).toBe(true)
    await page.reload()
    const region =
      resource === "bookmarks"
        ? page.getByRole("region", { name: "Saved references" })
        : resource === "preferences"
          ? page.getByTestId("preferences-settings")
          : page.getByTestId("character-recovery")
    await expect(region.getByText(/updat(?:e|ing) the app/)).toBeVisible()
    await expect(
      region.getByRole("button", { name: "Reload page" }),
    ).toBeVisible()
    await expect(region.getByRole("button", { name: /Rebuild/ })).toHaveCount(0)
    if (resource === "character") {
      await expect(
        page.getByTestId("rebuild-character-projection"),
      ).toBeDisabled()
    } else {
      await expect(page.getByTestId("name")).toHaveValue("Fox")
    }
    const version = await page.evaluate(async (namespace) => {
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
        return await new Promise<number>((resolve, reject) => {
          const request = db
            .transaction("projection-meta")
            .objectStore("projection-meta")
            .get(namespace)
          request.onsuccess = () => resolve(request.result.schemaVersion)
          request.onerror = () => reject(request.error)
        })
      } finally {
        db.close()
      }
    }, namespace)
    expect(version).toBe(999)
  })
}
