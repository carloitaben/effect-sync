import type { BrowserContext, Page } from "@playwright/test"
import { accountJournalDatabase } from "../src/app/AppRuntime.ts"
import {
  preferencesJournalDatabaseFor,
  type UserPreferenceSetting,
} from "../src/preferences/Preferences.ts"
import {
  expect,
  goOffline,
  openAs,
  openInContext,
  test,
  type SyncServer,
} from "./fixtures.ts"

const preference = (page: Page, setting: UserPreferenceSetting) =>
  page.getByTestId(`preference-${setting}`)

const openPreferences = async (
  context: BrowserContext,
  server: SyncServer,
  user = "alice",
) => {
  const page = await openInContext(context, server, user)
  await expect(page.getByTestId("preferences-settings")).toBeVisible()
  return page
}

const setPreference = async (
  page: Page,
  setting: UserPreferenceSetting,
  value: boolean,
) => {
  await preference(page, setting).click()
  await expect(preference(page, setting)).toBeChecked({ checked: value })
  await expect(page.getByTestId("preferences-save-status")).toContainText(
    "Saved on this device",
  )
}

const preferenceJournalFor = (server: SyncServer, userId: string) =>
  accountJournalDatabase(
    { serverUrl: server.url, userId },
    preferencesJournalDatabaseFor(userId),
  )

const readProjection = (page: Page) =>
  page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined)
      return {
        name: null,
        stores: [] as Array<string>,
        rows: [],
        progress: [],
        meta: [],
        bookmarks: [],
        characters: [],
        directory: [],
      }
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    const read = <A>(store: string): Promise<Array<A>> =>
      new Promise((resolve, reject) => {
        if (![...db.objectStoreNames].includes(store)) return resolve([])
        const request = db
          .transaction(store, "readonly")
          .objectStore(store)
          .getAll()
        request.onsuccess = () => resolve(request.result as Array<A>)
        request.onerror = () => reject(request.error)
      })
    const stores = [...db.objectStoreNames].sort()
    const rows = await read<{ setting: string; value: boolean }>(
      "preference-resource",
    )
    const progress = await read("projection-progress")
    const meta = await read<{ revision: number; schemaVersion: number }>(
      "projection-meta",
    )
    const bookmarks = await read("bookmark-resource")
    const characters = await read("character-resource")
    const directory = await read<{ snapshot: unknown; overlays: unknown }>(
      "directory-cache",
    )
    db.close()
    return {
      name,
      stores,
      rows,
      progress,
      meta,
      bookmarks,
      characters,
      directory,
    }
  })

/**
 * Snapshot every store of a durable journal. The derived preference rebuild must
 * leave entries, entry sequence, sources, and remote ids byte-identical.
 */
const readJournalState = (page: Page, database: string) =>
  page.evaluate(async (name) => {
    if (!(await indexedDB.databases()).some((value) => value.name === name))
      return null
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
    const stores = [...db.objectStoreNames].sort()
    const values: Record<string, Array<string>> = {}
    for (const store of stores)
      values[store] = (await read(store))
        .map((value) => JSON.stringify(value))
        .sort()
    db.close()
    return { name, stores, values }
  }, database)

test("two same-context offline tabs commit the native preference row before the network and keep it on reload", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const first = await openPreferences(context, server)
    const second = await openPreferences(context, server)
    await goOffline(first)
    await goOffline(second)
    await expect(first.getByTestId("sync-label")).toHaveText("offline (manual)")
    await expect(second.getByTestId("sync-label")).toHaveText(
      "offline (manual)",
    )

    const fresh = await readProjection(first)
    expect(fresh.rows).toEqual([])
    expect(fresh.stores).toEqual([
      "bookmark-resource",
      "character-resource",
      "directory-cache",
      "preference-resource",
      "projection-meta",
      "projection-progress",
    ])

    await setPreference(first, "showMatureContent", true)

    // The durable journal and the derived row/progress commit while offline.
    const projection = await readProjection(first)
    expect(projection.rows).toEqual([
      expect.objectContaining({ setting: "showMatureContent", value: true }),
    ])
    expect(projection.progress.length).toBeGreaterThan(0)
    expect(
      projection.meta.some(
        (row) => row.schemaVersion === 1 && row.revision > 0,
      ),
    ).toBe(true)
    const journal = await readJournalState(
      first,
      preferenceJournalFor(server, "alice"),
    )
    expect(journal).not.toBeNull()
    expect(journal?.values.entries ?? []).toHaveLength(1)

    // The peer refresh is local (no network wait): both tabs are offline.
    await expect(preference(second, "showMatureContent")).toBeChecked()

    await first.reload()
    await expect(first.getByTestId("sync-label")).toHaveText("offline (manual)")
    await expect(preference(first, "showMatureContent")).toBeChecked()
    expect((await readProjection(first)).rows).toHaveLength(1)
  } finally {
    await context.close()
  }
})

test("a tab that missed the preference hint rechecks durable state on focus", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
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
    const first = await openPreferences(context, server)
    const second = await openPreferences(context, server)
    await goOffline(first)
    await goOffline(second)

    await setPreference(first, "showMatureContent", true)
    await expect(preference(second, "showMatureContent")).not.toBeChecked()

    await second.evaluate(() => window.dispatchEvent(new Event("focus")))
    await expect(preference(second, "showMatureContent")).toBeChecked()
  } finally {
    await context.close()
  }
})

test("preference projections stay isolated across Bob/Alice/Bob", async ({
  browser,
  server,
}) => {
  const bobBefore = await openAs(browser, server, "bob")
  const alice = await openAs(browser, server, "alice")
  const bobAfter = await openAs(browser, server, "bob")
  try {
    await goOffline(alice)
    await setPreference(alice, "showMatureContent", true)

    await expect(preference(alice, "showMatureContent")).toBeChecked()
    await expect(preference(bobBefore, "showMatureContent")).not.toBeChecked()
    await expect(preference(bobAfter, "showMatureContent")).not.toBeChecked()

    await goOffline(bobAfter)
    await setPreference(bobAfter, "blurSensitiveImages", false)
    await expect(preference(bobAfter, "blurSensitiveImages")).not.toBeChecked()
    await expect(preference(alice, "blurSensitiveImages")).toBeChecked()
    await expect(preference(alice, "showMatureContent")).toBeChecked()
  } finally {
    await bobBefore.context().close()
    await alice.context().close()
    await bobAfter.context().close()
  }
})

test("signed out creates no anonymous preference store or account projection", async ({
  browser,
  server,
}) => {
  const page = await browser.newPage()
  try {
    await page.goto(`/?server=${encodeURIComponent(server.url)}`)
    await expect(page.getByRole("button", { name: "Sign in" })).toBeVisible()
    const databases = await page.evaluate(async () =>
      (await indexedDB.databases()).map((database) => database.name ?? ""),
    )
    expect(
      databases.filter((name) => name.includes(":account-projection")),
    ).toEqual([])
    expect(
      databases.filter((name) => name.includes("preferences-journal")),
    ).toEqual([])
  } finally {
    await page.close()
  }
})

test("a corrupt derived preference row shows a real error and an offline rebuild keeps journal ids, sequences, and sibling rows", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  // Pausing character sync does not pause preferences. Stop their shared server
  // so preferences stay offline across reload and rebuild.
  await server.stop()
  await setPreference(page, "showMatureContent", true)
  await page
    .getByRole("region", { name: "Character directory" })
    .getByRole("button", { name: "Bookmark Fox", exact: true })
    .click()
  await expect(
    page
      .getByRole("region", { name: "Saved references" })
      .getByRole("button", { name: "Fox", exact: true }),
  ).toBeVisible()

  const journalName = preferenceJournalFor(server, "alice")
  const initial = await readProjection(page)
  expect(initial.rows).toEqual([
    expect.objectContaining({ setting: "showMatureContent", value: true }),
  ])
  expect(initial.bookmarks).toHaveLength(1)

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
          .transaction("preference-resource", "readonly")
          .objectStore("preference-resource")
          .getAll()
        request.onsuccess = () => resolve(request.result)
        request.onerror = () => reject(request.error)
      },
    )
    const tx = db.transaction("preference-resource", "readwrite")
    for (const row of rows)
      tx.objectStore("preference-resource").put({ ...row, value: "bad" })
    await new Promise<void>((resolve, reject) => {
      tx.oncomplete = () => resolve()
      tx.onerror = () => reject(tx.error)
      tx.onabort = () => reject(tx.error)
    })
    db.close()
  })

  await page.reload()
  const before = {
    journal: await readJournalState(page, journalName),
    projection: await readProjection(page),
  }
  expect(before.journal).not.toBeNull()
  const settings = page.getByTestId("preferences-settings")
  await expect(settings.getByRole("alert")).toBeVisible()
  await expect(
    settings.getByText(/Could not open saved settings/),
  ).toContainText("projection read failed")
  // A typed ProjectionError is not proof that rows are stale: offer neutral
  // storage guidance with both reload and an explicit rebuild.
  await expect(
    settings.getByText(/could not be read from local storage/),
  ).toBeVisible()
  await expect(settings.getByText(/out of date/)).toHaveCount(0)
  await expect(
    settings.getByRole("button", { name: "Reload page" }),
  ).toBeVisible()
  // The corrupt row must never be presented as ordinary defaults.
  await expect(preference(page, "showMatureContent")).toHaveCount(0)

  const rebuild = settings.getByRole("button", {
    name: "Rebuild saved settings",
  })
  await expect(rebuild).toBeVisible()
  await rebuild.click()
  await expect(preference(page, "showMatureContent")).toBeChecked()
  await expect(settings.getByRole("alert")).toHaveCount(0)

  const after = {
    journal: await readJournalState(page, journalName),
    projection: await readProjection(page),
  }
  expect(after.journal).toEqual(before.journal)
  expect(after.projection.rows).toEqual([
    expect.objectContaining({ setting: "showMatureContent", value: true }),
  ])
  expect(after.projection.bookmarks).toEqual(before.projection.bookmarks)
  expect(after.projection.characters).toEqual(before.projection.characters)
  // The directory singleton's applied-snapshot ticket may advance as the
  // reloading tab re-reads its durable snapshot; its rows and overlays must not.
  expect(
    after.projection.directory.map((row) => ({
      snapshot: row.snapshot,
      overlays: row.overlays,
    })),
  ).toEqual(
    before.projection.directory.map((row) => ({
      snapshot: row.snapshot,
      overlays: row.overlays,
    })),
  )
})
