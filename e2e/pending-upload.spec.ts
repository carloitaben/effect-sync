import type { Page } from "@playwright/test"
import { expect, goOffline, goOnline, openAs, test } from "./fixtures.ts"

/**
 * BUG ISOLATION: an offline edit must drain after a replica rebuild, not only
 * converge on the server.
 *
 * Symptom under test: after switching away from a character and back (which
 * destroys and rebuilds the replica), going online uploads the edit — the
 * server and another client see it — but `pending` stays >= 1 forever and the
 * UI says "stuck: uploads not draining".
 *
 * Run: APP_PORT=3199 pnpm exec playwright test e2e/pending-upload.spec.ts --workers=1
 *
 * On failure the message dumps the IndexedDB upload checkpoint, the persisted
 * remote id and the app's EventLog log tail, which separates the two possible
 * causes: a stale/mismatched remote id (several `remoteEntryId` rows or a
 * `debug.remoteId` that does not match the row key) vs. the upload checkpoint
 * write itself failing (repeated EventJournalError lines in the log panel).
 */

interface JournalDiagnostics {
  readonly remoteProgress: ReadonlyArray<unknown>
  readonly entries: number
  readonly sequences: number
  readonly sources: ReadonlyArray<{
    readonly entryId: string
    readonly remoteId: string
  }>
  readonly knownRemoteId: string | null
}

const readJournal = (page: Page, database = "journal:alice:fox") =>
  page.evaluate(async (database): Promise<JournalDiagnostics> => {
    const decode = (key: IDBValidKey): string => {
      if (typeof key === "string") return key
      if (key instanceof ArrayBuffer) return new Uint8Array(key).join(",")
      if (ArrayBuffer.isView(key))
        return new Uint8Array(key.buffer, key.byteOffset, key.byteLength).join(
          ",",
        )
      if (Array.isArray(key)) return key.map(decode).join("|")
      return String(key)
    }
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(database)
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
    const remoteProgress = await read<{ remoteId: IDBValidKey }>(
      "remoteEntryId",
    )
    const entries = await read("entries")
    const sequences = await read("entrySequence")
    const sources: Array<[string, string]> = []
    await new Promise<void>((resolve, reject) => {
      const request = db
        .transaction("entrySource", "readonly")
        .objectStore("entrySource")
        .openCursor()
      request.onsuccess = () => {
        const cursor = request.result
        if (!cursor) return resolve()
        sources.push([decode(cursor.key), decode(cursor.value as IDBValidKey)])
        cursor.continue()
      }
      request.onerror = () => reject(request.error)
    })
    db.close()
    return {
      remoteProgress,
      entries: entries.length,
      sequences: sequences.length,
      sources: sources.map(([entryId, remoteId]) => ({ entryId, remoteId })),
      knownRemoteId: localStorage.getItem(`eventlog-remote-id:${database}`),
    }
  }, database)

const waitForPendingZero = async (page: Page, timeout = 15_000) => {
  const deadline = Date.now() + timeout
  let last = ""
  while (Date.now() < deadline) {
    last = (await page.getByTestId("pending").textContent()) ?? ""
    if (last === "pending: 0") return
    await page.waitForTimeout(250)
  }
  const diagnostics = await readJournal(page)
  const status = await page.getByTestId("sync-status").textContent()
  const debugPanel = await page.locator(".debug").textContent()
  throw new Error(
    `pending never reached 0: ${last}\n` +
      `status: ${status}\n` +
      `journal: ${JSON.stringify(diagnostics, null, 2)}\n` +
      `debug panel tail: ${debugPanel?.slice(-2500)}`,
  )
}

/** The server accepted the edit and the other client sees it. */
const expectAcceptedByServer = async (
  alice: Page,
  bob: Page,
  server: { readonly url: string },
  name: string,
) => {
  await expect(bob.getByTestId("name")).toHaveValue(name, { timeout: 20_000 })
  expect(
    await (
      await alice.context().request.get(`${server.url}/characters/fox`)
    ).json(),
  ).toMatchObject({ name })
  // Upload accepted; only the local checkpoint is still suspect.
  await waitForPendingZero(alice)
}

test("control: an offline edit drains without a replica rebuild", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")

  await goOffline(alice)
  await expect(alice.getByTestId("sync-label")).toHaveText("offline (manual)")
  await alice.getByTestId("name").fill("No rebuild")
  await expect(alice.getByTestId("pending")).toHaveText("pending: 1")
  await goOnline(alice)

  await expectAcceptedByServer(alice, bob, server, "No rebuild")
})

test("REPRO: pending drains after a character-switch rebuild uploads the edit", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")

  await goOffline(alice)
  await expect(alice.getByTestId("sync-label")).toHaveText("offline (manual)")
  await alice.getByTestId("name").fill("Switched offline")
  await expect(alice.getByTestId("pending")).toHaveText("pending: 1")
  await expect(
    alice
      .getByRole("region", { name: "Character directory" })
      .getByRole("button", { name: "Switched offline", exact: true }),
  ).toBeVisible()

  // Away long enough for the fox replica to be destroyed (idle TTL 400ms), then back.
  await alice
    .getByRole("region", { name: "Character directory" })
    .getByRole("button", { name: "Wolf", exact: true })
    .click()
  await expect(alice.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
    {
      timeout: 20_000,
    },
  )
  await expect(alice.getByTestId("incoming-catch-up")).toHaveText(
    "incoming catch-up: unverified",
  )
  await alice.waitForTimeout(4000)
  await alice
    .getByRole("region", { name: "Character directory" })
    .getByRole("button", { name: "Switched offline", exact: true })
    .click()
  await expect(alice.getByTestId("name")).toHaveValue("Switched offline")
  await expect(alice.getByTestId("sync-label")).toHaveText("offline (manual)")
  // A rebuild replayed the durable journal (a fresh activation, same journal).
  const events = (await alice.getByTestId("recent-events").textContent()) ?? ""
  expect(events).toContain("rehydrate boot")

  await goOnline(alice)
  await expectAcceptedByServer(alice, bob, server, "Switched offline")
})
