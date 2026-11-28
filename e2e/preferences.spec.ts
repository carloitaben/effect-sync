import type { BrowserContext, Page } from "@playwright/test"
import {
  type UserPreferenceSetting,
  preferencesJournalDatabaseFor,
} from "../src/preferences/Preferences.ts"
import { expect, test, type SyncServer } from "./fixtures.ts"

const openPreferences = async (
  context: BrowserContext,
  server: SyncServer,
  user = "alice",
) => {
  const page = await context.newPage()
  await page.goto(
    `/?user=${user}&character=fox&server=${encodeURIComponent(server.url)}`,
  )
  await expect(page.getByTestId("preferences-settings")).toBeVisible()
  await expect(page.getByTestId("sync-label")).toHaveText("synchronized")
  return page
}

const preference = (page: Page, setting: UserPreferenceSetting) =>
  page.getByTestId(`preference-${setting}`)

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

const journalEntryCount = (page: Page, database: string) =>
  page.evaluate(async (name) => {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    const count = await new Promise<number>((resolve, reject) => {
      const request = db
        .transaction("entries", "readonly")
        .objectStore("entries")
        .count()
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    db.close()
    return count
  }, database)

type EventLogSocketStats = {
  readonly created: number
  readonly active: number
}

type SocketProbeWindow = Window & {
  readonly __eventLogSocketStats?: () => EventLogSocketStats
}

const trackEventLogSockets = (context: BrowserContext) =>
  context.addInitScript(() => {
    const sockets: WebSocket[] = []
    const NativeWebSocket = window.WebSocket
    window.WebSocket = new Proxy(NativeWebSocket, {
      construct(target, args, newTarget) {
        const socket = Reflect.construct(target, args, newTarget) as WebSocket
        if (String(args[0]).includes("/eventlog")) sockets.push(socket)
        return socket
      },
    })
    Object.defineProperty(window, "__eventLogSocketStats", {
      value: () => ({
        created: sockets.length,
        active: sockets.filter(
          (socket) => socket.readyState !== WebSocket.CLOSED,
        ).length,
      }),
    })
  })

const eventLogSocketStats = (page: Page) =>
  page.evaluate(
    () =>
      (window as SocketProbeWindow).__eventLogSocketStats?.() ?? {
        created: 0,
        active: 0,
      },
  )

const withServerStopped = async <A>(
  server: SyncServer,
  writeLocally: () => Promise<A>,
) => {
  await server.stop()
  try {
    await expect(fetch(`${server.url}/users`)).rejects.toThrow()
    return await writeLocally()
  } finally {
    await server.start()
  }
}

test("defaults, local persistence, shared offline tabs, and account isolation", async ({
  browser,
  server,
}) => {
  const device = await browser.newContext()
  const peerDevice = await browser.newContext()
  try {
    const first = await openPreferences(device, server)
    const second = await openPreferences(device, server)
    const peer = await openPreferences(peerDevice, server)
    const aliceJournal = preferencesJournalDatabaseFor("alice")
    const bobJournal = preferencesJournalDatabaseFor("bob")

    await expect(preference(first, "showMatureContent")).not.toBeChecked()
    await expect(preference(first, "blurSensitiveImages")).toBeChecked()
    await expect(preference(first, "showUnlistedCharacters")).not.toBeChecked()
    await expect.poll(() => journalEntryCount(first, aliceJournal)).toBe(0)

    await withServerStopped(server, async () => {
      await setPreference(first, "showMatureContent", true)
      await expect(preference(second, "showMatureContent")).toBeChecked()
      await expect(preference(peer, "showMatureContent")).not.toBeChecked()
      await expect.poll(() => journalEntryCount(first, aliceJournal)).toBe(1)

      await first.reload()
      await expect(preference(first, "showMatureContent")).toBeChecked()
      await expect.poll(() => journalEntryCount(first, aliceJournal)).toBe(1)

      await setPreference(second, "showUnlistedCharacters", true)
      await expect(preference(first, "showUnlistedCharacters")).toBeChecked()
      await setPreference(first, "blurSensitiveImages", false)
      await expect(preference(second, "blurSensitiveImages")).not.toBeChecked()
      await expect(preference(peer, "showUnlistedCharacters")).not.toBeChecked()
      await expect(preference(peer, "blurSensitiveImages")).toBeChecked()
      await expect.poll(() => journalEntryCount(first, aliceJournal)).toBe(3)

      await first.getByTestId("character").selectOption("wolf")
      await expect(preference(first, "showMatureContent")).toBeChecked()
      await first.getByTestId("character").selectOption("fox")

      await first.getByTestId("user").selectOption("bob")
      await expect(preference(first, "showMatureContent")).not.toBeChecked()
      await expect(preference(first, "blurSensitiveImages")).toBeChecked()
      await expect(
        preference(first, "showUnlistedCharacters"),
      ).not.toBeChecked()
      await expect.poll(() => journalEntryCount(first, bobJournal)).toBe(0)

      await first.getByTestId("user").selectOption("alice")
      await expect(preference(first, "showMatureContent")).toBeChecked()
      await expect(preference(first, "showUnlistedCharacters")).toBeChecked()
      await expect(preference(first, "blurSensitiveImages")).not.toBeChecked()
      await expect(first.getByTestId("name")).toHaveValue("Fox")
    })

    await expect(preference(peer, "showMatureContent")).toBeChecked()
    await expect(preference(peer, "showUnlistedCharacters")).toBeChecked()
    await expect(preference(peer, "blurSensitiveImages")).not.toBeChecked()
    await expect.poll(() => journalEntryCount(first, aliceJournal)).toBe(3)
  } finally {
    await device.close()
    await peerDevice.close()
  }
})

test("character and preferences remotes share one account WebSocket", async ({
  browser,
  server,
}) => {
  const device = await browser.newContext()
  const peerDevice = await browser.newContext()
  try {
    await trackEventLogSockets(device)
    const first = await openPreferences(device, server)
    const peer = await openPreferences(peerDevice, server)
    await expect(first.getByTestId("name")).toHaveValue("Fox")
    await expect(peer.getByTestId("name")).toHaveValue("Fox")
    const initialSockets = await eventLogSocketStats(first)
    expect(initialSockets).toEqual({ created: 1, active: 1 })

    await first.getByTestId("name").fill("Online fox")
    await expect(peer.getByTestId("name")).toHaveValue("Online fox")

    await first.getByTestId("toggle-online").click()
    await expect(first.getByTestId("sync-label")).toHaveText("offline (manual)")
    await expect
      .poll(() => eventLogSocketStats(first))
      .toEqual({ created: initialSockets.created, active: 1 })

    await setPreference(first, "showMatureContent", true)
    await expect(preference(peer, "showMatureContent")).toBeChecked()
    await first.getByTestId("name").fill("Offline fox")
    await first.getByTestId("name").press("Tab")
    await expect(peer.getByTestId("name")).toHaveValue("Online fox")

    await first.getByTestId("toggle-online").click()
    await expect(peer.getByTestId("name")).toHaveValue("Offline fox")
    await expect
      .poll(() => eventLogSocketStats(first))
      .toEqual({ created: initialSockets.created, active: 1 })

    await withServerStopped(server, async () => {
      await first.reload()
      await expect(first.getByTestId("preferences-settings")).toBeVisible()
      await expect(first.getByTestId("name")).toHaveValue("Offline fox")
      await expect(preference(first, "showMatureContent")).toBeChecked()
    })
    await expect(first.getByTestId("sync-label")).toHaveText("synchronized")
    await expect(peer.getByTestId("sync-label")).toHaveText("synchronized")
    await expect
      .poll(async () => (await eventLogSocketStats(first)).active)
      .toBe(1)
  } finally {
    await device.close()
    await peerDevice.close()
  }
})

test("separate Alice devices merge fields and keep the newer per-setting assignment", async ({
  browser,
  server,
}) => {
  const olderDevice = await browser.newContext()
  const newerDevice = await browser.newContext()
  try {
    const older = await openPreferences(olderDevice, server)
    const newer = await openPreferences(newerDevice, server)

    await withServerStopped(server, async () => {
      await setPreference(older, "showMatureContent", true)
      await setPreference(newer, "showMatureContent", true)
      await setPreference(newer, "showMatureContent", false)
      await setPreference(older, "blurSensitiveImages", false)
      await setPreference(newer, "showUnlistedCharacters", true)
    })

    for (const page of [older, newer]) {
      await expect(preference(page, "showMatureContent")).not.toBeChecked()
      await expect(preference(page, "blurSensitiveImages")).not.toBeChecked()
      await expect(preference(page, "showUnlistedCharacters")).toBeChecked()
    }
  } finally {
    await olderDevice.close()
    await newerDevice.close()
  }
})
