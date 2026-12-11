import type { Page } from "@playwright/test"
import { expect, goOffline, openInContext, test } from "./fixtures.ts"

/** A well-formed database row whose cached snapshot no longer decodes. */
const corruptDirectoryRow = {
  key: "directory",
  snapshot: "not-an-array",
  snapshotKnown: true,
  overlays: [],
  counter: "10",
  lastAppliedSnapshotTicket: 9,
}

const instrumentCharacterJournals = () => {
  const names: Array<string> = []
  ;(window as unknown as { __idbOpens: Array<string> }).__idbOpens = names
  const original = IDBFactory.prototype.open
  ;(window as unknown as { __restoreIdbOpen?: () => void }).__restoreIdbOpen =
    () => {
      IDBFactory.prototype.open = original
    }
  IDBFactory.prototype.open = function (
    name: string | undefined,
    version?: number,
  ) {
    names.push(String(name))
    if (String(name).includes("character-journal"))
      throw new Error(`character journal opened: ${name}`)
    return version === undefined
      ? original.call(this, String(name))
      : original.call(this, String(name), version)
  }
}

const directoryProjectionName = (page: Page) =>
  page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined) throw new Error("account projection missing")
    return name
  })

const readDirectoryCache = (page: Page) =>
  page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined) throw new Error("account projection missing")
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    try {
      return await new Promise<Record<string, unknown> | undefined>(
        (resolve, reject) => {
          const request = db
            .transaction("directory-cache", "readonly")
            .objectStore("directory-cache")
            .get("directory")
          request.onsuccess = () => resolve(request.result)
          request.onerror = () => reject(request.error)
        },
      )
    } finally {
      db.close()
    }
  })

const writeCorruptDirectoryCache = (page: Page) =>
  page.evaluate(async (corrupt) => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection"))
    if (name === undefined) throw new Error("account projection missing")
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction("directory-cache", "readwrite")
        tx.objectStore("directory-cache").put(corrupt)
        tx.oncomplete = () => resolve()
        tx.onerror = () => reject(tx.error)
      })
    } finally {
      db.close()
    }
  }, corruptDirectoryRow)

const journalName = (page: Page) =>
  page.evaluate(async () => {
    const name = (await indexedDB.databases())
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":character-journal:fox"))
    return name ?? null
  })

const journalEntryCount = (page: Page, name: string) =>
  page.evaluate(async (name) => {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    try {
      return await new Promise<number>((resolve, reject) => {
        const request = db
          .transaction("entries", "readonly")
          .objectStore("entries")
          .count()
        request.onsuccess = () => resolve(request.result)
        request.onerror = () => reject(request.error)
      })
    } finally {
      db.close()
    }
  }, name)

const signInDirectoryOnly = async (
  page: import("@playwright/test").Page,
  serverUrl: string,
) => {
  await page.goto(`/?character=&server=${encodeURIComponent(serverUrl)}`)
  const email = page.getByLabel("Email")
  const directoryRegion = page.getByRole("region", {
    name: "Character directory",
  })
  await Promise.race([
    email.waitFor({ timeout: 20_000 }).catch(() => undefined),
    directoryRegion.waitFor({ timeout: 20_000 }).catch(() => undefined),
  ])
  if (await email.isVisible().catch(() => false)) {
    await email.fill("alice@example.test")
    await page.getByLabel("Password").fill("Demo-only-password-123!")
    await page.getByRole("button", { name: "Sign in" }).click()
  }
  await expect(
    directoryRegion.getByRole("button", { name: "Fox", exact: true }),
  ).toBeVisible({ timeout: 20_000 })
}

test("an inactive directory filters, sorts, and reloads without opening character journals", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  await context.addInitScript(instrumentCharacterJournals)
  const page = await context.newPage()
  try {
    await signInDirectoryOnly(page, server.url)
    const region = page.getByRole("region", { name: "Character directory" })
    await expect(page.getByTestId("name")).toHaveCount(0)
    await expect(
      region.getByRole("button", { name: "Wolf", exact: true }),
    ).toBeVisible()

    await page.getByLabel("Search name or species").fill("wolf")
    await expect(
      region.getByRole("button", { name: "Wolf", exact: true }),
    ).toBeVisible()
    await expect(
      region.getByRole("button", { name: "Fox", exact: true }),
    ).toHaveCount(0)
    await page.getByLabel("Search name or species").fill("")
    await page.getByLabel("Sort by").selectOption("species")
    await page.getByLabel("Order").selectOption("desc")
    await expect(region.getByRole("row")).toHaveCount(3)

    const beforeReload = await page.evaluate(
      () => (window as unknown as { __idbOpens: Array<string> }).__idbOpens,
    )
    expect(
      beforeReload.some((name) => name.includes("character-journal")),
    ).toBe(false)

    await page.reload()
    await expect(
      region.getByRole("button", { name: "Fox", exact: true }),
    ).toBeVisible()
    await expect(page.getByTestId("name")).toHaveCount(0)

    // Resume/refresh signals re-read only the account tables for an inactive
    // directory; they must not open a character journal either.
    await page.evaluate(() => {
      document.dispatchEvent(new Event("visibilitychange"))
      window.dispatchEvent(new Event("focus"))
      window.dispatchEvent(new Event("online"))
    })
    await expect(
      region.getByRole("button", { name: "Fox", exact: true }),
    ).toBeVisible()
    const afterReload = await page.evaluate(
      () => (window as unknown as { __idbOpens: Array<string> }).__idbOpens,
    )
    expect(afterReload.some((name) => name.includes("character-journal"))).toBe(
      false,
    )
    expect(
      afterReload.some((name) => name.includes("account-projection")),
    ).toBe(true)
  } finally {
    await context.close()
  }
})

test("a peer local write is visible in a directory-only tab without opening its journal", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const active = await openInContext(context, server, "alice")
    await context.addInitScript(instrumentCharacterJournals)
    const directory = await context.newPage()
    await signInDirectoryOnly(directory, server.url)
    await expect(directory.getByTestId("name")).toHaveCount(0)

    await goOffline(active)
    await active.getByTestId("name").fill("Offline peer name")
    await active.getByTestId("name").blur()

    const region = directory.getByRole("region", {
      name: "Character directory",
    })
    await expect(
      region.getByRole("button", { name: "Offline peer name", exact: true }),
    ).toBeVisible()
    await expect(region.getByText("Local changes pending")).toBeVisible()

    // Closing the editor immediately keeps the directory display fresh from the
    // durable pending cache; it never waits for a network refresh of the row.
    await active.close()
    await expect(
      region.getByRole("button", { name: "Offline peer name", exact: true }),
    ).toBeVisible()
    await expect(region.getByText("Local changes pending")).toBeVisible()

    const opens = await directory.evaluate(
      () => (window as unknown as { __idbOpens: Array<string> }).__idbOpens,
    )
    expect(opens.some((name) => name.includes("character-journal"))).toBe(false)
  } finally {
    await context.close()
  }
})

test("a corrupt directory cache shows manual derived-reset guidance and never repairs over the network", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  await context.addInitScript(instrumentCharacterJournals)
  const page = await context.newPage()
  const directoryRequests: Array<string> = []
  page.on("request", (request) => {
    if (new URL(request.url()).pathname.endsWith("/directory"))
      directoryRequests.push(request.url())
  })
  try {
    await signInDirectoryOnly(page, server.url)
    const region = page.getByRole("region", { name: "Character directory" })
    await expect(
      region.getByRole("button", { name: "Fox", exact: true }),
    ).toBeVisible()
    const projection = await directoryProjectionName(page)
    const requestsBefore = directoryRequests.length

    await writeCorruptDirectoryCache(page)
    const refresh = region.getByRole("button", {
      name: "Refresh",
      exact: true,
    })
    await refresh.click()

    // The invalid cache is a visible blocking state with manual derived-reset
    // guidance; the refresh button cannot be used to paper over it.
    await expect(region.getByRole("alert")).toContainText(
      "reset only the derived",
    )
    await expect(region.getByText(/account-projection/)).toBeVisible()
    await expect(refresh).toBeDisabled()

    // No automatic network repair, no rewrite, no database delete, no journal.
    expect(directoryRequests.length).toBe(requestsBefore)
    expect(await readDirectoryCache(page)).toEqual(corruptDirectoryRow)
    expect(
      (await page.evaluate(() => indexedDB.databases())).map(
        (database) => database.name,
      ),
    ).toContain(projection)
    const opens = await page.evaluate(
      () => (window as unknown as { __idbOpens: Array<string> }).__idbOpens,
    )
    expect(opens.some((name) => name.includes("character-journal"))).toBe(false)

    // A storage error is visible offline too: losing the network must not hide
    // the manual derived-reset guidance or re-enable Refresh.
    await context.setOffline(true)
    await expect(region.getByRole("alert")).toContainText(
      "reset only the derived",
    )
    await expect(refresh).toBeDisabled()
    expect(await readDirectoryCache(page)).toEqual(corruptDirectoryRow)
  } finally {
    await page
      .evaluate(() => {
        ;(
          window as unknown as { __restoreIdbOpen?: () => void }
        ).__restoreIdbOpen?.()
      })
      .catch(() => undefined)
    await context.close()
  }
})

test("an active-character write against a corrupt cache keeps the derived-reset guidance", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  const page = await openInContext(context, server, "alice")
  const directoryRequests: Array<string> = []
  page.on("request", (request) => {
    if (new URL(request.url()).pathname.endsWith("/directory"))
      directoryRequests.push(request.url())
  })
  try {
    const region = page.getByRole("region", { name: "Character directory" })
    const journal = await journalName(page)
    expect(journal).not.toBeNull()
    const entriesBefore = await journalEntryCount(page, journal!)
    const requestsBefore = directoryRequests.length

    await writeCorruptDirectoryCache(page)
    // The active binding reconciles this committed local write against the
    // corrupt cache and reports the failure back to the directory client.
    await page.getByTestId("name").fill("Local blocked edit")
    await page.getByTestId("name").blur()

    // The reported failure must not replace the manual derived-reset guidance
    // with the generic unavailable error.
    await expect(region.getByRole("alert")).toContainText(
      "reset only the derived",
    )
    await expect(
      region.getByRole("button", { name: "Refresh", exact: true }),
    ).toBeDisabled()
    await expect(page.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
    )
    await expect(page.getByTestId("name")).toHaveValue("Local blocked edit")

    // The cache failure neither repairs over the network nor duplicates the
    // durable journal entry.
    expect(directoryRequests.length).toBe(requestsBefore)
    expect(await journalEntryCount(page, journal!)).toBe(entriesBefore + 1)
    expect(await readDirectoryCache(page)).toEqual(corruptDirectoryRow)
  } finally {
    await context.close()
  }
})
