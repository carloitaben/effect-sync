import type { BrowserContext, Page } from "@playwright/test"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import * as Schema from "effect/Schema"
import {
  type UserPreferenceSetting,
  UserPreferenceAssignment,
  preferencesJournalDatabaseFor,
} from "../src/preferences/Preferences.ts"
import { accountJournalDatabase } from "../src/sync/ReplicaRuntime.ts"
import { expect, openInContext, test, type SyncServer } from "./fixtures.ts"

declare global {
  interface Window {
    __armJournalHintDrop: () => void
    __droppedJournalHint: boolean
    __holdJournalRecovery: boolean
    __journalRecoveryListeners: Record<string, number>
    __journalRecoveryEvents: Record<string, number>
    __journalRecoveryCallbacks: Record<string, number>
  }
}

const openPreferences = async (
  context: BrowserContext,
  server: SyncServer,
  user = "alice",
) => {
  const page = await openInContext(context, server, user)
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

const journalEntries = (page: Page, database: string) =>
  page.evaluate(async (name) => {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name)
      request.onsuccess = () => resolve(request.result)
      request.onerror = () => reject(request.error)
    })
    const entries = await new Promise<
      Array<{ event: string; primaryKey: string; payload: Array<number> }>
    >((resolve, reject) => {
      const request = db
        .transaction("entries", "readonly")
        .objectStore("entries")
        .getAll()
      request.onsuccess = () =>
        resolve(
          request.result.map(
            (entry: {
              event: string
              primaryKey: string
              payload: Uint8Array
            }) => ({
              event: entry.event,
              primaryKey: entry.primaryKey,
              payload: Array.from(entry.payload),
            }),
          ),
        )
      request.onerror = () => reject(request.error)
    })
    db.close()
    return entries
  }, database)

const journalEntryCount = async (page: Page, database: string) =>
  (await journalEntries(page, database)).length

const decodePreferencePayload = Schema.decodeUnknownSync(
  SchemaBinary.toCodec(UserPreferenceAssignment.payload),
)

const preferenceJournalFor = (server: SyncServer, userId: string) =>
  accountJournalDatabase(
    { serverUrl: server.url, userId },
    preferencesJournalDatabaseFor(userId),
  )

/** The browser replica stores a logical database under its generation suffix. */
const preferenceJournalInPage = (page: Page, logicalDatabase: string) =>
  page.evaluate((logical) => {
    const generation =
      window.localStorage.getItem(`replica-generation:${logical}`) ?? "0"
    return `${logical}:${generation}`
  }, logicalDatabase)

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
  const bobDevice = await browser.newContext()
  try {
    const first = await openPreferences(device, server)
    const second = await openPreferences(device, server)
    const peer = await openPreferences(peerDevice, server)
    const bob = await openPreferences(bobDevice, server, "bob")
    const aliceJournal = await preferenceJournalInPage(
      first,
      preferenceJournalFor(server, "alice"),
    )
    const bobJournal = await preferenceJournalInPage(
      bob,
      preferenceJournalFor(server, "bob"),
    )

    await expect(preference(first, "showMatureContent")).not.toBeChecked()
    await expect(preference(first, "blurSensitiveImages")).toBeChecked()
    await expect(preference(first, "showUnlistedCharacters")).not.toBeChecked()
    await expect(preference(bob, "showMatureContent")).not.toBeChecked()
    await expect(preference(bob, "blurSensitiveImages")).toBeChecked()
    await expect(preference(bob, "showUnlistedCharacters")).not.toBeChecked()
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

      await first
        .getByRole("region", { name: "Character directory" })
        .getByRole("button", { name: "Wolf", exact: true })
        .click()
      await expect(preference(first, "showMatureContent")).toBeChecked()
      await first
        .getByRole("region", { name: "Character directory" })
        .getByRole("button", { name: "Fox", exact: true })
        .click()

      await expect.poll(() => journalEntryCount(bob, bobJournal)).toBe(0)
      await expect(preference(bob, "showMatureContent")).not.toBeChecked()
    })

    await expect(preference(peer, "showMatureContent")).toBeChecked()
    await expect(preference(peer, "showUnlistedCharacters")).toBeChecked()
    await expect(preference(peer, "blurSensitiveImages")).not.toBeChecked()
    await expect.poll(() => journalEntryCount(first, aliceJournal)).toBe(3)
  } finally {
    await device.close()
    await peerDevice.close()
    await bobDevice.close()
  }
})

test("preferences recover from IndexedDB on focus after a cross-tab journal hint is lost", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  await context.addInitScript(
    (preferenceHintChannel) => {
      const NativeBroadcastChannel = window.BroadcastChannel
      let armed = false
      let dropped = false
      window.BroadcastChannel = class extends NativeBroadcastChannel {
        postMessage(message: unknown) {
          if (armed && this.name === preferenceHintChannel) {
            armed = false
            dropped = true
            return
          }
          super.postMessage(message)
        }
      }
      Object.defineProperty(window, "__droppedJournalHint", {
        get: () => dropped,
      })
      window.__armJournalHintDrop = () => {
        armed = true
      }

      // Keep recovery callbacks from running on this peer until the test
      // explicitly dispatches a focus event. The journal write still commits.
      const recoveryEvents = new Set(["focus", "pageshow", "visibilitychange"])
      const recoveryListeners: Record<string, number> = {}
      const observedEvents: Record<string, number> = {}
      const invokedCallbacks: Record<string, number> = {}
      window.__journalRecoveryListeners = recoveryListeners
      window.__journalRecoveryEvents = observedEvents
      window.__journalRecoveryCallbacks = invokedCallbacks
      // Capture the native method before overriding the prototype; reading it
      // dynamically would recurse into the override below.
      const nativeAdd = Reflect.get(
        EventTarget.prototype,
        "addEventListener",
      ) as EventTarget["addEventListener"]
      const add = (
        target: EventTarget,
        type: string,
        listener: EventListenerOrEventListenerObject | null,
        options?: boolean | AddEventListenerOptions,
      ) => nativeAdd.call(target, type, listener, options)
      EventTarget.prototype.addEventListener = function (
        type,
        listener,
        options,
      ) {
        if (
          (this === window || this === document) &&
          recoveryEvents.has(type) &&
          listener !== null
        ) {
          recoveryListeners[type] = (recoveryListeners[type] ?? 0) + 1
          const wrapped: EventListener = (event) => {
            observedEvents[type] = (observedEvents[type] ?? 0) + 1
            if (window.__holdJournalRecovery) {
              return
            }
            invokedCallbacks[type] = (invokedCallbacks[type] ?? 0) + 1
            if (typeof listener === "function") listener.call(this, event)
            else listener.handleEvent(event)
          }
          return add(this, type, wrapped, options)
        }
        return add(this, type, listener, options)
      }
      window.__holdJournalRecovery = true
    },
    // Generation 0 for a fresh context; the physical store appends the suffix.
    `effect-eventlog-hints:${preferenceJournalFor(server, "alice")}:0`,
  )

  const first = await openPreferences(context, server)
  const second = await openPreferences(context, server)
  const aliceJournal = await preferenceJournalInPage(
    first,
    preferenceJournalFor(server, "alice"),
  )
  const setting = preference(first, "showMatureContent")
  await expect(preference(second, "showMatureContent")).not.toBeChecked()
  for (const event of ["focus", "pageshow", "visibilitychange"]) {
    await expect
      .poll(() =>
        second.evaluate(
          (type) => window.__journalRecoveryListeners[type] ?? 0,
          event,
        ),
      )
      .toBeGreaterThan(0)
  }
  await second.bringToFront()

  await withServerStopped(server, async () => {
    await first.evaluate(() => {
      window.__armJournalHintDrop()
    })

    await setting.evaluate((element: HTMLInputElement) => element.click())
    await expect(setting).toBeChecked()
    await expect(first.getByTestId("preferences-save-status")).toContainText(
      "Saved on this device",
    )
    await expect
      .poll(() => first.evaluate(() => window.__droppedJournalHint))
      .toBe(true)
    await expect.poll(() => journalEntryCount(first, aliceJournal)).toBe(1)
    const [committedEntry] = await journalEntries(first, aliceJournal)
    expect(committedEntry).toBeDefined()
    if (committedEntry === undefined) {
      throw new Error("expected a committed preference journal entry")
    }
    const intendedAssignment = UserPreferenceAssignment.set({
      setting: "showMatureContent",
      value: true,
    })
    expect(committedEntry.event).toBe(UserPreferenceAssignment.tag)
    expect(committedEntry.primaryKey).toBe(
      UserPreferenceAssignment.primaryKey(intendedAssignment.payload),
    )
    expect(
      decodePreferencePayload(new Uint8Array(committedEntry.payload)),
    ).toEqual(intendedAssignment.payload)
    // The peer has not received a hint and remains stale while its recovery
    // callbacks are held.
    await expect(preference(second, "showMatureContent")).not.toBeChecked()
    const callbacksBeforeSuppression = await second.evaluate(() => ({
      events: { ...window.__journalRecoveryEvents },
      callbacks: { ...window.__journalRecoveryCallbacks },
    }))
    await second.evaluate(() => {
      window.dispatchEvent(new Event("focus"))
    })
    await expect
      .poll(() =>
        second.evaluate(
          (before) =>
            (window.__journalRecoveryEvents.focus ?? 0) >
            (before.events.focus ?? 0),
          callbacksBeforeSuppression,
        ),
      )
      .toBe(true)
    await expect
      .poll(() =>
        second.evaluate(
          (before) =>
            (window.__journalRecoveryCallbacks.focus ?? 0) ===
            (before.callbacks.focus ?? 0),
          callbacksBeforeSuppression,
        ),
      )
      .toBe(true)
    await expect(preference(second, "showMatureContent")).not.toBeChecked()
    const callbacksBeforeFocus = await second.evaluate(() => ({
      events: { ...window.__journalRecoveryEvents },
      callbacks: { ...window.__journalRecoveryCallbacks },
    }))
    await second.evaluate(() => {
      window.__holdJournalRecovery = false
      // Dispatch a synthetic focus DOM event in this browser page. This reaches
      // the real BrowserPlatform listener, without claiming OS-level focus.
      window.dispatchEvent(new Event("focus"))
    })
    await expect
      .poll(() =>
        second.evaluate(
          (before) =>
            (window.__journalRecoveryEvents.focus ?? 0) >
            (before.events.focus ?? 0),
          callbacksBeforeFocus,
        ),
      )
      .toBe(true)
    await expect
      .poll(() =>
        second.evaluate(
          (before) =>
            (window.__journalRecoveryCallbacks.focus ?? 0) >
            (before.callbacks.focus ?? 0),
          callbacksBeforeFocus,
        ),
      )
      .toBe(true)
    await expect(preference(second, "showMatureContent")).toBeChecked()
    await expect(setting).toBeChecked()
  })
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
