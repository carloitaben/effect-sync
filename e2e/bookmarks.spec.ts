import type { Page } from "@playwright/test"
import { BookmarkProjectionTable } from "../src/bookmarks/BookmarkProjection.ts"
import {
  bookmarkStoreIdFor,
  bookmarksJournalDatabaseFor,
} from "../src/bookmarks/Bookmarks.ts"
import { ProgressTable } from "../src/replication/Projection.ts"
import { accountJournalDatabase } from "../src/sync/ReplicaRuntime.ts"
import {
  expect,
  openAs,
  openInContext,
  test,
  type SyncServer,
} from "./fixtures.ts"

const savedReferences = (page: Page) =>
  page.getByRole("region", { name: "Saved references" })
const directory = (page: Page) =>
  page.getByRole("region", { name: "Character directory" })
const savedButton = (page: Page, name: string) =>
  savedReferences(page).getByRole("button", { name, exact: true })

/** Test-side native inspection; no application probe or debug route. */
const storageCounts = (page: Page, server: SyncServer, userId: string) =>
  page.evaluate(
    async ({ projectionDatabase, journalDatabase, rowStore, ledgerStore }) => {
      const open = (name: string) =>
        new Promise<IDBDatabase>((resolve, reject) => {
          const request = indexedDB.open(name)
          request.onsuccess = () => resolve(request.result)
          request.onerror = () => reject(request.error)
        })
      const count = (db: IDBDatabase, store: string) =>
        new Promise<number>((resolve, reject) => {
          const request = db
            .transaction(store, "readonly")
            .objectStore(store)
            .count()
          request.onsuccess = () => resolve(request.result)
          request.onerror = () => reject(request.error)
        })
      const projection = await open(projectionDatabase)
      const journal = await open(journalDatabase)
      try {
        return {
          rows: await count(projection, rowStore),
          applied: await count(projection, ledgerStore),
          journalEntries: await count(journal, "entries"),
        }
      } finally {
        projection.close()
        journal.close()
      }
    },
    {
      projectionDatabase: accountJournalDatabase(
        { serverUrl: server.url, userId },
        "projection",
      ),
      journalDatabase: accountJournalDatabase(
        { serverUrl: server.url, userId },
        bookmarksJournalDatabaseFor(userId),
      ),
      rowStore: BookmarkProjectionTable.tableName,
      ledgerStore: ProgressTable.tableName,
    },
  )

/**
 * Test-only native read counter. It wraps the same prototype methods the
 * app's query builder calls, forwards every call unchanged, and every counter
 * is removed/restored in a finally. There is no application hook.
 */
const installBookmarkReadCounter = (page: Page) =>
  page.evaluate((storeName) => {
    type CounterWindow = typeof window & {
      __p05BookmarkReads?: { reads: number }
      __p05RestoreBookmarkReads?: () => void
    }
    const view = window as CounterWindow
    if (view.__p05BookmarkReads !== undefined) return
    const state = { reads: 0 }
    view.__p05BookmarkReads = state
    const indexProto = IDBIndex.prototype as unknown as {
      getAll: (...args: Array<unknown>) => IDBRequest
    }
    const storeProto = IDBObjectStore.prototype as unknown as {
      getAll: (...args: Array<unknown>) => IDBRequest
    }
    const originalIndex = indexProto.getAll
    const originalStore = storeProto.getAll
    indexProto.getAll = function (this: IDBIndex, ...args: Array<unknown>) {
      if (this.objectStore.name === storeName) state.reads += 1
      return originalIndex.apply(this, args)
    }
    storeProto.getAll = function (
      this: IDBObjectStore,
      ...args: Array<unknown>
    ) {
      if (this.name === storeName) state.reads += 1
      return originalStore.apply(this, args)
    }
    view.__p05RestoreBookmarkReads = () => {
      indexProto.getAll = originalIndex
      storeProto.getAll = originalStore
      delete view.__p05BookmarkReads
      delete view.__p05RestoreBookmarkReads
    }
  }, BookmarkProjectionTable.tableName)

const bookmarkReads = (page: Page) =>
  page.evaluate(() => {
    const view = window as typeof window & {
      __p05BookmarkReads?: { reads: number }
    }
    return view.__p05BookmarkReads?.reads ?? -1
  })

const restoreBookmarkReadCounter = (page: Page) =>
  page.evaluate(() => {
    const view = window as typeof window & {
      __p05RestoreBookmarkReads?: () => void
    }
    view.__p05RestoreBookmarkReads?.()
  })

test("bookmarks persist across reload and device; revoked targets stay private and removable", async ({
  browser,
  server,
}) => {
  const firstDevice = await browser.newContext()
  const secondDevice = await browser.newContext()
  try {
    const alice = await openAs(browser, server, "alice")
    const bob = await openInContext(firstDevice, server, "bob")
    const bobDirectory = bob.getByRole("region", {
      name: "Character directory",
    })
    const saved = bob.getByRole("region", { name: "Saved references" })

    await bobDirectory.getByRole("button", { name: "Bookmark Fox" }).click()
    await expect(
      saved.getByRole("button", { name: "Fox", exact: true }),
    ).toBeVisible()

    await bob.reload()
    await expect(
      bob
        .getByRole("region", { name: "Saved references" })
        .getByRole("button", {
          name: "Fox",
          exact: true,
        }),
    ).toBeVisible()

    const bobOnSecondDevice = await openInContext(secondDevice, server, "bob")
    const secondSaved = bobOnSecondDevice.getByRole("region", {
      name: "Saved references",
    })
    await expect(
      secondSaved.getByRole("button", { name: "Fox", exact: true }),
    ).toBeVisible()

    const access = alice.getByRole("region", { name: "Character access" })
    await access.getByLabel("Existing user").selectOption("bob")
    await access.getByRole("button", { name: "Remove access" }).click()

    for (const page of [bob, bobOnSecondDevice]) {
      const directory = page.getByRole("region", {
        name: "Character directory",
      })
      await directory.getByRole("button", { name: "Refresh" }).click()
      await expect(
        directory.getByRole("button", { name: "Fox", exact: true }),
      ).toHaveCount(0)
      const references = page.getByRole("region", {
        name: "Saved references",
      })
      await expect(references.getByText("Unavailable reference")).toBeVisible()
      const referenceText = (await references.innerText()).toLowerCase()
      expect(referenceText).not.toContain("fox")
      expect(referenceText).not.toContain("bob")
      expect(referenceText).not.toContain("owner")
      expect(referenceText).not.toContain("editor")
      expect(referenceText).not.toContain("viewer")
      expect(referenceText).toContain("remove")
    }

    await bob
      .getByRole("region", { name: "Saved references" })
      .getByRole("button", {
        name: "Remove saved reference unavailable character",
      })
      .click()
    await expect(
      bob
        .getByRole("region", { name: "Saved references" })
        .getByText("No saved references."),
    ).toBeVisible()
  } finally {
    await firstDevice.close()
    await secondDevice.close()
  }
})

test("a local bookmark commits offline, reaches a peer tab, and reloads from the projection", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const first = await openInContext(context, server, "bob")
    const peer = await openInContext(context, server, "bob")
    await expect(
      savedReferences(first).getByText("No saved references."),
    ).toBeVisible()
    await expect(
      savedReferences(peer).getByText("No saved references."),
    ).toBeVisible()
    // Both mounted queries opened the shared projection before the write.
    expect(await storageCounts(first, server, "bob")).toMatchObject({
      rows: 0,
      applied: 0,
    })

    await context.setOffline(true)
    const startedAt = Date.now()
    await directory(first).getByRole("button", { name: "Bookmark Fox" }).click()
    // Read-your-write: journal commit plus awaited projection materialization,
    // with no server round trip.
    await expect(savedButton(first, "Fox")).toBeVisible()
    const localLatencyMs = Date.now() - startedAt
    console.log(`[p05] offline bookmark click to visible: ${localLatencyMs}ms`)
    expect(localLatencyMs).toBeLessThan(5_000)

    const durable = await storageCounts(first, server, "bob")
    expect(durable).toMatchObject({ rows: 1, applied: 1, journalEntries: 1 })

    // The peer tab reads the same IndexedDB projection and wakes on the
    // cross-tab hint; it does not reapply the journal entry.
    await expect(savedButton(peer, "Fox")).toBeVisible({ timeout: 15_000 })
    expect((await storageCounts(peer, server, "bob")).applied).toBe(1)

    await context.setOffline(false)
    const beforeReload = await storageCounts(first, server, "bob")
    await first.reload()
    await expect(savedButton(first, "Fox")).toBeVisible()
    const afterReload = await storageCounts(first, server, "bob")
    // The journal is still read in full on startup; the durable ledger proves
    // rows were not materialized again.
    expect(afterReload.applied).toBe(beforeReload.applied)
    expect(afterReload.journalEntries).toBe(beforeReload.journalEntries)
    expect(afterReload.rows).toBe(1)
  } finally {
    await context.close()
  }
})

test("a separate device change appears in both original tabs", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  const otherDevice = await browser.newContext()
  try {
    const first = await openInContext(context, server, "bob")
    const second = await openInContext(context, server, "bob")
    const device = await openInContext(otherDevice, server, "bob")

    await directory(device)
      .getByRole("button", { name: "Bookmark Fox" })
      .click()
    for (const page of [first, second, device]) {
      await expect(savedButton(page, "Fox")).toBeVisible({ timeout: 15_000 })
    }

    await savedReferences(device)
      .getByRole("button", { name: "Remove saved reference Fox" })
      .click()
    for (const page of [first, second, device]) {
      await expect(
        savedReferences(page).getByText("No saved references."),
      ).toBeVisible({ timeout: 15_000 })
    }
  } finally {
    await context.close()
    await otherDevice.close()
  }
})

test("a cross-tab refresh and a redundant projection invalidation keep focus, selection, and DOM", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const writer = await openInContext(context, server, "bob")
    const reader = await openInContext(context, server, "bob")
    await directory(writer)
      .getByRole("button", { name: "Bookmark Fox" })
      .click()
    await expect(savedButton(reader, "Fox")).toBeVisible({ timeout: 15_000 })

    // Stable handles and local input state in the reader.
    const name = reader.getByTestId("name")
    await name.click()
    await reader.evaluate(() => {
      const input = document.querySelector<HTMLInputElement>(
        '[data-testid="name"]',
      )
      if (input === null) throw new Error("missing name input")
      input.setSelectionRange(1, 3)
      Object.defineProperty(input, "__p05Sentinel", { value: "kept" })
    })
    await reader.evaluate(() => {
      const control = document.querySelector(
        '[aria-label="Remove saved reference Fox"]',
      )
      if (control === null) throw new Error("missing saved reference")
      Object.defineProperty(control, "__p05Sentinel", { value: "kept" })
    })

    await installBookmarkReadCounter(reader)
    try {
      // A real cross-tab commit updates the list while the reader is focused,
      // and the test counter observes the reader's actual query read.
      const beforeCommit = await bookmarkReads(reader)
      await directory(writer)
        .getByRole("button", { name: "Bookmark Wolf" })
        .click()
      await expect(savedButton(reader, "Wolf")).toBeVisible({ timeout: 15_000 })
      await expect
        .poll(() => bookmarkReads(reader))
        .toBeGreaterThan(beforeCommit)
      expect(await savedButton(reader, "Fox").isVisible()).toBe(true)

      // A redundant projection hint invalidates the same collection with no row
      // change. It must cause an actual bookmark-resource read before we make
      // any DOM-stability claim; an ignored or wrong store id cannot pass.
      const beforeHint = await bookmarkReads(reader)
      const projectionDatabase = accountJournalDatabase(
        { serverUrl: server.url, userId: "bob" },
        "projection",
      )
      const storeId = bookmarkStoreIdFor("bob")
      await reader.evaluate(
        ({ database, storeId, table }) => {
          const channel = new BroadcastChannel(
            `effect-projection-hints:${database}`,
          )
          channel.postMessage({
            type: "projection",
            storeId,
            keys: { [`${storeId}:${table}`]: [] },
            all: [],
          })
          channel.close()
        },
        {
          database: projectionDatabase,
          storeId,
          table: BookmarkProjectionTable.tableName,
        },
      )
      await expect.poll(() => bookmarkReads(reader)).toBeGreaterThan(beforeHint)

      const stability = await reader.evaluate(() => {
        const sentinel = (element: Element | null) =>
          (element as (Element & { readonly __p05Sentinel?: string }) | null)
            ?.__p05Sentinel
        const input = document.querySelector<HTMLInputElement>(
          '[data-testid="name"]',
        )
        const control = document.querySelector(
          '[aria-label="Remove saved reference Fox"]',
        )
        return {
          namePreserved: sentinel(input) === "kept",
          controlPreserved: sentinel(control) === "kept",
          nameFocused: document.activeElement === input,
          selection:
            input === null ? null : [input.selectionStart, input.selectionEnd],
          visibleRows: document.querySelectorAll(
            'button[aria-label^="Remove saved reference"]',
          ).length,
        }
      })
      expect(stability).toMatchObject({
        namePreserved: true,
        controlPreserved: true,
        nameFocused: true,
        selection: [1, 3],
        visibleRows: 2,
      })
    } finally {
      await restoreBookmarkReadCounter(reader).catch(() => undefined)
    }
  } finally {
    await context.close()
  }
})

test("bookmarks are isolated by account across sign out and account switch", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const page = await openInContext(context, server, "bob")
    await directory(page).getByRole("button", { name: "Bookmark Fox" }).click()
    await expect(savedButton(page, "Fox")).toBeVisible()

    await page.getByRole("button", { name: "Sign out" }).click()
    await expect(page.getByLabel("Email")).toBeVisible()
    await page.getByLabel("Email").fill("alice@example.test")
    await page.getByLabel("Password").fill("Demo-only-password-123!")
    await page.getByRole("button", { name: "Sign in" }).click()
    await expect(page.getByText("Account: Alice")).toBeVisible()
    await expect(
      savedReferences(page).getByText("No saved references."),
    ).toBeVisible({ timeout: 15_000 })

    await page.getByRole("button", { name: "Sign out" }).click()
    await expect(page.getByLabel("Email")).toBeVisible()
    await page.getByLabel("Email").fill("bob@example.test")
    await page.getByLabel("Password").fill("Demo-only-password-123!")
    await page.getByRole("button", { name: "Sign in" }).click()
    await expect(page.getByText("Account: Bob")).toBeVisible()
    await expect(savedButton(page, "Fox")).toBeVisible({ timeout: 15_000 })
  } finally {
    await context.close()
  }
})
