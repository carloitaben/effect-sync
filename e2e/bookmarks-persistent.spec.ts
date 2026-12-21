import type { Page } from "@playwright/test"
import { expect, goOffline, openAs, openInContext, test } from "./fixtures.ts"
import { removeProjectionMetadata } from "./projection-fixture.ts"

const saved = (page: Page) =>
  page.getByRole("region", { name: "Saved references" })
const savedBookmark = (page: Page, name = "Fox") =>
  saved(page).getByRole("button", { name, exact: true })
const bookmarkButton = (page: Page) =>
  page.getByRole("button", { name: "Bookmark character", exact: true })

const addBookmark = async (page: Page) => {
  await bookmarkButton(page).click()
  await expect(savedBookmark(page)).toBeVisible()
}

const readProjection = (page: Page) =>
  page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined)
      return { name: null, rows: [], progress: [], meta: [] }
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    const read = <A>(store: string): Promise<Array<A>> =>
      new Promise((resolve, reject) => {
        const request = db
          .transaction(store, "readonly")
          .objectStore(store)
          .getAll()
        request.onsuccess = () => resolve(request.result as Array<A>)
        request.onerror = () => reject(request.error)
      })
    const rows = await read<{ characterId: string }>("bookmark-resource")
    const progress = await read("projection-progress")
    const meta = await read<{ revision: number; schemaVersion: number }>(
      "projection-meta",
    )
    db.close()
    return { name, rows, progress, meta }
  })

const readJournalState = (page: Page) =>
  page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes("bookmarks-journal"))
    if (name === undefined) return { ids: [], sequences: [] }
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    const read = <A>(store: string): Promise<Array<A>> =>
      new Promise((resolve, reject) => {
        const request = db
          .transaction(store, "readonly")
          .objectStore(store)
          .getAll()
        request.onsuccess = () => resolve(request.result as Array<A>)
        request.onerror = () => reject(request.error)
      })
    const entries = await read<{ id: unknown }>("entries")
    const sequences = await read<unknown>("entrySequence")
    db.close()
    return {
      ids: entries.map((entry) => JSON.stringify(entry.id)).sort(),
      sequences: sequences.map((value) => JSON.stringify(value)).sort(),
    }
  })

const projectionName = (page: Page) =>
  page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined)
      throw new Error("account projection database missing")
    return name
  })

test("two same-context offline tabs share a committed bookmark projection", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const first = await openInContext(context, server, "alice")
    const second = await openInContext(context, server, "alice")
    await goOffline(first)
    await goOffline(second)
    await expect(first.getByTestId("sync-label")).toHaveText("offline (manual)")
    await expect(saved(second).getByText("No saved references.")).toBeVisible()

    await addBookmark(first)

    // The journal and derived rows/progress commit before the mutation is done.
    const projection = await readProjection(first)
    expect(projection.rows).toMatchObject([{ characterId: "fox" }])
    expect(projection.progress.length).toBeGreaterThan(0)
    expect(projection.meta[0]?.revision).toBeGreaterThan(0)

    // The peer refresh is local: no network wait, both tabs are offline.
    await expect(savedBookmark(second)).toBeVisible()

    await second.reload()
    await expect(second.getByTestId("sync-label")).toHaveText(
      "offline (manual)",
    )
    await expect(savedBookmark(second)).toBeVisible()
  } finally {
    await context.close()
  }
})

test("a separate-context peer import reconciles both same-account tabs", async ({
  browser,
  server,
}) => {
  const firstContext = await browser.newContext()
  const peerContext = await browser.newContext()
  try {
    const first = await openInContext(firstContext, server, "alice")
    const second = await openInContext(firstContext, server, "alice")
    const peer = await openInContext(peerContext, server, "alice")

    await addBookmark(peer)

    await expect(savedBookmark(first)).toBeVisible({ timeout: 25_000 })
    await expect(savedBookmark(second)).toBeVisible({ timeout: 25_000 })

    await first.reload()
    await expect(savedBookmark(first)).toBeVisible()
  } finally {
    await firstContext.close()
    await peerContext.close()
  }
})

test("bookmark projections stay isolated across Bob/Alice/Bob", async ({
  browser,
  server,
}) => {
  const bobBefore = await openAs(browser, server, "bob")
  const alice = await openAs(browser, server, "alice")
  const bobAfter = await openAs(browser, server, "bob")
  try {
    await addBookmark(alice)
    await expect(savedBookmark(alice)).toBeVisible()
    await expect(
      saved(bobBefore).getByText("No saved references."),
    ).toBeVisible()
    await expect(
      saved(bobAfter).getByText("No saved references."),
    ).toBeVisible()

    // Bob writes a different bookmark; it must not appear for Alice.
    await bobAfter
      .getByRole("region", { name: "Character directory" })
      .getByRole("button", { name: "Bookmark Wolf", exact: true })
      .click()
    await expect(savedBookmark(bobAfter, "Wolf")).toBeVisible()
    await expect(savedBookmark(alice, "Fox")).toBeVisible()
    await expect(
      saved(alice).getByRole("button", { name: "Wolf", exact: true }),
    ).toHaveCount(0)
  } finally {
    await bobBefore.context().close()
    await alice.context().close()
    await bobAfter.context().close()
  }
})

test("a tab that missed the hint rechecks on focus, pageshow, and visibility", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  // Drop content-free journal hints so the second tab genuinely misses the
  // cross-tab notification; resume must recheck the durable journal itself.
  await context.addInitScript(() => {
    const NativeBroadcastChannel = window.BroadcastChannel
    window.BroadcastChannel = class extends NativeBroadcastChannel {
      postMessage(message: unknown) {
        if (this.name.startsWith("effect-eventlog-hints:")) return
        super.postMessage(message)
      }
    }
  })
  try {
    const first = await openInContext(context, server, "alice")
    const second = await openInContext(context, server, "alice")
    await goOffline(first)
    await goOffline(second)

    await addBookmark(first)
    await expect(saved(second).getByText("No saved references.")).toBeVisible()
    await second.evaluate(() => window.dispatchEvent(new Event("focus")))
    await expect(savedBookmark(second)).toBeVisible()

    // Remove while the second tab is still missing hints, then resume with
    // pageshow instead of focus.
    await first
      .getByRole("region", { name: "Saved references" })
      .getByRole("button", { name: "Remove saved reference Fox" })
      .click()
    await expect(saved(first).getByText("No saved references.")).toBeVisible()
    await expect(savedBookmark(second)).toBeVisible()
    await second.evaluate(() => window.dispatchEvent(new Event("pageshow")))
    await expect(saved(second).getByText("No saved references.")).toBeVisible()

    // Add again and resume with visibilitychange.
    await addBookmark(first)
    await expect(saved(second).getByText("No saved references.")).toBeVisible()
    await second.evaluate(() =>
      document.dispatchEvent(new Event("visibilitychange")),
    )
    await expect(savedBookmark(second)).toBeVisible()
  } finally {
    await context.close()
  }
})

test("a redundant hint re-runs the native read without remounting the saved reference", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  await addBookmark(page)
  const item = savedBookmark(page)
  await item.evaluate((element) => {
    ;(element as HTMLElement).dataset.stableNode = "keep"
    ;(element as HTMLElement).focus()
  })
  await page.evaluate(() => {
    const store = IDBObjectStore.prototype
    const index = IDBIndex.prototype
    const originalStoreGetAll = Reflect.get(
      store,
      "getAll",
    ) as typeof store.getAll
    const originalIndexGetAll = Reflect.get(
      index,
      "getAll",
    ) as typeof index.getAll
    ;(
      window as typeof window & { __restoreGetAll?: () => void }
    ).__restoreGetAll = () => {
      store.getAll = originalStoreGetAll
      index.getAll = originalIndexGetAll
    }
    ;(
      window as typeof window & { __bookmarkGetAll?: number }
    ).__bookmarkGetAll = 0
    store.getAll = function (this: IDBObjectStore, ...args) {
      if (this.name === "bookmark-resource")
        (
          window as typeof window & { __bookmarkGetAll: number }
        ).__bookmarkGetAll += 1
      return originalStoreGetAll.apply(this, args)
    }
    index.getAll = function (this: IDBIndex, ...args) {
      if (this.objectStore.name === "bookmark-resource")
        (
          window as typeof window & { __bookmarkGetAll: number }
        ).__bookmarkGetAll += 1
      return originalIndexGetAll.apply(this, args)
    }
  })
  try {
    const before = await page.evaluate(
      () =>
        (window as typeof window & { __bookmarkGetAll: number })
          .__bookmarkGetAll,
    )
    await page.evaluate(async () => {
      const journal = (await indexedDB.databases())
        .map((database) => database.name)
        .find((candidate) => candidate?.includes("bookmarks-journal"))
      if (journal === undefined) throw new Error("bookmark journal missing")
      // Redundant content-free hint: no journal entry changed.
      const channel = new BroadcastChannel(`effect-eventlog-hints:${journal}`)
      channel.postMessage({ type: "journal" })
      channel.close()
    })
    await expect
      .poll(() =>
        page.evaluate(
          () =>
            (window as typeof window & { __bookmarkGetAll: number })
              .__bookmarkGetAll,
        ),
      )
      .toBeGreaterThan(before)
    expect(await item.getAttribute("data-stable-node")).toBe("keep")
    expect(
      await item.evaluate((element) => element === document.activeElement),
    ).toBe(true)
  } finally {
    await page.evaluate(() => {
      ;(
        window as typeof window & { __restoreGetAll: () => void }
      ).__restoreGetAll()
    })
  }
})

test("a corrupt derived projection offers a local rebuild that recovers offline and keeps journal ids", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  await addBookmark(page)
  await goOffline(page)
  const before = await readJournalState(page)

  expect(before.ids.length).toBeGreaterThan(0)
  await removeProjectionMetadata(page, "bookmarks:alice")
  await page.reload()
  const region = saved(page)
  await expect(region.getByRole("alert")).toContainText(
    "Could not open saved references",
  )
  await expect(region.getByText("No saved references.")).toHaveCount(0)
  const rebuild = region.getByRole("button", {
    name: "Rebuild saved references",
  })
  await expect(rebuild).toBeVisible()
  await page.context().setOffline(true)
  await rebuild.click()

  await expect(savedBookmark(page)).toBeVisible()
  expect(await readJournalState(page)).toEqual(before)
  await page.context().setOffline(false)
})

test("a pure projection read fault shows neutral storage guidance with reload and rebuild", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  await addBookmark(page)
  await goOffline(page)

  // Corrupt the derived row itself so the next read is a ProjectionError,
  // not a ProjectionRepairRequired. Rebuild must still recover it.
  await page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined) throw new Error("account projection missing")
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    const rows = await new Promise<Array<Record<string, unknown>>>(
      (resolve, reject) => {
        const request = db
          .transaction("bookmark-resource", "readonly")
          .objectStore("bookmark-resource")
          .getAll()
        request.onsuccess = () => resolve(request.result)
        request.onerror = () => reject(request.error)
      },
    )
    const tx = db.transaction("bookmark-resource", "readwrite")
    for (const row of rows)
      tx.objectStore("bookmark-resource").put({ ...row, createdAt: "bad" })
    await new Promise<void>((resolve, reject) => {
      tx.oncomplete = () => resolve()
      tx.onerror = () => reject(tx.error)
      tx.onabort = () => reject(tx.error)
    })
    db.close()
  })

  await page.reload()
  const region = saved(page)
  await expect(region.getByRole("alert")).toContainText(
    "Could not open saved references",
  )
  await expect(
    region.getByText(/could not be read from local storage/),
  ).toBeVisible()
  // Not a known-stale diagnosis: no out-of-date claim.
  await expect(region.getByText(/out of date/)).toHaveCount(0)
  await expect(
    region.getByRole("button", { name: "Reload page" }),
  ).toBeVisible()
  const rebuild = region.getByRole("button", {
    name: "Rebuild saved references",
  })
  await expect(rebuild).toBeVisible()
  await rebuild.click()
  await expect(savedBookmark(page)).toBeVisible()
  await expect(region.getByText(/Could not open saved references/)).toHaveCount(
    0,
  )
})

test("a newer projection discovered during rebuild switches to update guidance", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  await addBookmark(page)
  await removeProjectionMetadata(page, "bookmarks:alice")
  await page.reload()
  const region = saved(page)
  const rebuild = region.getByRole("button", {
    name: "Rebuild saved references",
  })
  await expect(rebuild).toBeVisible()
  const database = await projectionName(page)
  await page.evaluate(async (name) => {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction("projection-meta", "readwrite")
        tx.objectStore("projection-meta").put({
          namespace: "bookmarks:alice",
          schemaVersion: 999,
          revision: 1,
        })
        tx.oncomplete = () => resolve()
        tx.onerror = () => reject(tx.error)
        tx.onabort = () => reject(tx.error)
      })
    } finally {
      db.close()
    }
  }, database)
  await rebuild.click()
  await expect(region.getByText(/Reload after updating the app/)).toBeVisible()
  await expect(
    region.getByRole("button", { name: "Reload page" }),
  ).toBeVisible()
  await expect(rebuild).toHaveCount(0)
})

test("a newer database version shows reload guidance instead of silent reload", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  await addBookmark(page)
  const database = await projectionName(page)

  const version = await page.evaluate(async (name) => {
    const db = (await indexedDB.databases()).find((item) => item.name === name)
    if (!db?.version) throw new Error("projection version missing")
    ;(window as Window & { __upgradeMarker?: boolean }).__upgradeMarker = true
    return db.version
  }, database)
  const transition = await page.evaluate(
    async ({ name, version }) => {
      return await new Promise<{ old: number; next: number }>(
        (resolve, reject) => {
          const request = indexedDB.open(name, version + 1)
          let transition: { old: number; next: number } | undefined
          request.onupgradeneeded = (event) => {
            transition = { old: event.oldVersion, next: event.newVersion ?? 0 }
          }
          request.onsuccess = () => {
            request.result.close()
            if (!transition) return reject(new Error("upgrade did not run"))
            resolve(transition)
          }
          request.onerror = () => reject(request.error)
          request.onblocked = () => reject(new Error("upgrade blocked"))
        },
      )
    },
    { name: database, version },
  )
  expect(transition).toEqual({ old: version, next: version + 1 })

  const region = saved(page)
  await expect(region.getByRole("alert")).toContainText(
    "Could not open saved references",
  )
  await expect(
    region.getByText(/Saved references were created by a newer version/),
  ).toBeVisible()
  await expect(
    region.getByRole("button", { name: "Reload page" }),
  ).toBeVisible()
  // No silent reload happened. The character projection shares the blocked
  // account database, so the editor offers its own reload/recovery state.
  await expect(page.getByTestId("character-recovery")).toBeVisible()
  expect(
    await page.evaluate(
      () => (window as Window & { __upgradeMarker?: boolean }).__upgradeMarker,
    ),
  ).toBe(true)
  await expect(
    page.getByText(/Character data could not be opened/),
  ).toBeVisible()
  expect(await page.getByTestId("name").count()).toBe(0)
})

test("the fresh account schema creates and roundtrips the directory cache store", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  await addBookmark(page)

  const stored = await page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined) throw new Error("account projection missing")
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    if (![...db.objectStoreNames].includes("directory-cache")) {
      db.close()
      throw new Error("directory-cache missing")
    }
    const row = {
      key: "directory",
      snapshot: [
        {
          id: "fox",
          name: "Fox",
          species: "red fox",
          status: "draft",
          isArchived: false,
          role: "owner",
        },
      ],
      snapshotKnown: true,
      overlays: [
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
      ],
      counter: 3,
      lastAppliedSnapshotTicket: 1,
    }
    await new Promise<void>((resolve, reject) => {
      const tx = db.transaction("directory-cache", "readwrite")
      tx.objectStore("directory-cache").put(row)
      tx.oncomplete = () => resolve()
      tx.onerror = () => reject(tx.error)
      tx.onabort = () => reject(tx.error)
    })
    const read = await new Promise<Record<string, unknown>>(
      (resolve, reject) => {
        const request = db
          .transaction("directory-cache", "readonly")
          .objectStore("directory-cache")
          .get("directory")
        request.onsuccess = () => resolve(request.result)
        request.onerror = () => reject(request.error)
      },
    )
    db.close()
    return read
  })

  expect(stored).toEqual({
    key: "directory",
    snapshot: [
      {
        id: "fox",
        name: "Fox",
        species: "red fox",
        status: "draft",
        isArchived: false,
        role: "owner",
      },
    ],
    snapshotKnown: true,
    overlays: [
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
    ],
    counter: 3,
    lastAppliedSnapshotTicket: 1,
  })
})
