import type { Page } from "@playwright/test"
import {
  expect,
  goOffline,
  goOnline,
  openAs,
  openInContext,
  test,
} from "./fixtures.ts"

const projectionName = async (page: Page) => {
  const names = await page.evaluate(() => indexedDB.databases())
  return (
    names
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":account-projection")) ?? null
  )
}

const journalName = async (page: Page) => {
  const names = await page.evaluate(() => indexedDB.databases())
  return (
    names
      .map((database) => database.name)
      .find((candidate) => candidate?.includes(":character-journal:fox")) ??
    null
  )
}

const journalEntries = (page: Page, name: string) =>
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

const corruptSchema = (page: Page, name: string) =>
  page.evaluate(async (name) => {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    try {
      const rows = await new Promise<Array<Record<string, unknown>>>(
        (resolve, reject) => {
          const read = db
            .transaction("projection-meta", "readonly")
            .objectStore("projection-meta")
            .getAll()
          read.onsuccess = () => resolve(read.result as never)
          read.onerror = () => reject(read.error)
        },
      )
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction("projection-meta", "readwrite")
        const store = tx.objectStore("projection-meta")
        for (const row of rows) store.put({ ...row, schemaVersion: 999 })
        tx.oncomplete = () => resolve()
        tx.onerror = () => reject(tx.error)
      })
    } finally {
      db.close()
    }
  }, name)

test("character scalar and outfit edits persist across reload and offline edits", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  expect(await projectionName(page)).not.toBeNull()

  await page.getByTestId("name").fill("Persistent fox")
  await page.getByTestId("name").blur()
  await page.getByRole("button", { name: "Add outfit" }).click()
  const outfit = page.locator('input[data-testid^="outfit-"]')
  await expect(outfit).toHaveCount(1)
  const outfitId = await outfit.getAttribute("data-testid")
  await outfit.fill("Travel clothes")
  await outfit.blur()
  await expect(page.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )

  // B3: the destructive discard button is gone; the rebuild capability remains.
  await expect(page.getByTestId("discard-replica")).toHaveCount(0)
  await expect(page.getByTestId("rebuild-character-projection")).toBeVisible()

  await page.reload()
  await expect(page.getByTestId("name")).toHaveValue("Persistent fox")
  await expect(page.getByTestId(outfitId!)).toHaveValue("Travel clothes")

  await goOffline(page)
  await page.getByTestId("name").fill("Offline rename")
  await page.getByTestId("name").blur()
  await expect(page.getByTestId("pending")).toContainText("1")
  await page.reload()
  await expect(page.getByTestId("name")).toHaveValue("Offline rename")
  await expect(page.getByTestId(outfitId!)).toHaveValue("Travel clothes")
  await goOnline(page)
  await expect(page.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
})

test("a corrupt derived schema recovers through a local rebuild without touching journal or Yjs", async ({
  browser,
  server,
}) => {
  const page = await openAs(browser, server, "alice")
  const journal = (await journalName(page))!
  const bioBefore = await page.getByTestId("bio").inputValue()
  await page.getByTestId("name").fill("Rebuild fox")
  await page.getByTestId("name").blur()
  await page.getByRole("button", { name: "Add outfit" }).click()
  const outfit = page.locator('input[data-testid^="outfit-"]')
  await outfit.fill("Survivor")
  await outfit.blur()
  const entriesBefore = await journalEntries(page, journal)
  const projection = (await projectionName(page))!

  await corruptSchema(page, projection)
  await page.reload()

  const recovery = page.getByTestId("character-recovery")
  await expect(recovery).toBeVisible()
  await expect(recovery.getByRole("alert")).toContainText(
    "Could not read character",
  )
  await expect(
    recovery.getByText(/out of date with the local journal/),
  ).toBeVisible()
  await recovery
    .getByRole("button", { name: "Rebuild character projection" })
    .click()

  await expect(page.getByTestId("name")).toHaveValue("Rebuild fox")
  await expect(page.getByTestId("bio")).toHaveValue(bioBefore)
  await expect(
    page.getByRole("button", { name: "Remove outfit Survivor" }),
  ).toBeVisible()
  expect(await journalEntries(page, journal)).toBe(entriesBefore)
  await expect(page.getByTestId("character-recovery")).toHaveCount(0)
})

test("two tabs converge and Bob's account never reads Alice's projection", async ({
  browser,
  server,
}) => {
  const aliceContext = await browser.newContext()
  const alice = await openInContext(aliceContext, server, "alice")
  const alicePeer = await openInContext(aliceContext, server, "alice")
  const bob = await openAs(browser, server, "bob")

  await alice.getByTestId("name").fill("Shared fox")
  await alice.getByTestId("name").blur()
  await expect(alicePeer.getByTestId("name")).toHaveValue("Shared fox")
  await expect(bob.getByTestId("name")).toHaveValue("Shared fox")

  const bio = alice.getByTestId("bio")
  await bio.click()
  await bio.evaluate((el: HTMLTextAreaElement) => el.setSelectionRange(0, 0))
  await alice.keyboard.type("Shared ")
  await expect(alicePeer.getByTestId("bio")).toHaveValue(/Shared /)

  const aliceProjection = (await projectionName(alice))!
  const bobProjection = (await projectionName(bob))!
  expect(aliceProjection).not.toBe(bobProjection)
})
