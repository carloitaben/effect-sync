import type { BrowserContext, Page } from "@playwright/test"
import {
  goOffline,
  goOnline,
  test,
  expect,
  type SyncServer,
  openInContext,
} from "./fixtures.ts"

const openPage = async (
  context: BrowserContext,
  server: SyncServer,
  user = "alice",
) => {
  return openInContext(context, server, user)
}

const setOffline = async (page: Page) => {
  await goOffline(page)
  await expect(page.getByTestId("sync-label")).toHaveText("offline (manual)")
}

test("journal refresh wakes on focus and browser listeners are scoped", async ({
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

    const listenerTypes = new Set(["focus", "pageshow", "visibilitychange"])
    const stats = {
      added: {} as Record<string, number>,
      removed: {} as Record<string, number>,
    }
    Object.defineProperty(window, "__replicaListeners", { value: stats })
    const add = Reflect.get(
      EventTarget.prototype,
      "addEventListener",
    ) as EventTarget["addEventListener"]
    const remove = Reflect.get(
      EventTarget.prototype,
      "removeEventListener",
    ) as EventTarget["removeEventListener"]
    EventTarget.prototype.addEventListener = function (
      type,
      listener,
      options,
    ) {
      if ((this === window || this === document) && listenerTypes.has(type)) {
        stats.added[type] = (stats.added[type] ?? 0) + 1
      }
      return add.call(this, type, listener, options)
    }
    EventTarget.prototype.removeEventListener = function (
      type,
      listener,
      options,
    ) {
      if ((this === window || this === document) && listenerTypes.has(type)) {
        stats.removed[type] = (stats.removed[type] ?? 0) + 1
      }
      return remove.call(this, type, listener, options)
    }
  })

  try {
    const first = await openInContext(context, server, "alice")
    const second = await openInContext(context, server, "alice")
    const added = await second.evaluate(() => {
      const stats = (
        window as typeof window & {
          __replicaListeners: { added: Record<string, number> }
        }
      ).__replicaListeners
      return stats.added
    })
    for (const type of ["focus", "pageshow", "visibilitychange"]) {
      expect(added[type] ?? 0).toBeGreaterThan(0)
    }
    await setOffline(first)
    await setOffline(second)
    await first.getByTestId("name").fill("Refreshed on focus")
    await expect(first.getByTestId("pending")).toContainText("1")
    await expect(second.getByTestId("name")).toHaveValue("Fox")

    await second.evaluate(() => window.dispatchEvent(new Event("focus")))
    await expect(second.getByTestId("name")).toHaveValue("Refreshed on focus")

    const removedBeforeSwitch = await second.evaluate(() => {
      const stats = (
        window as typeof window & {
          __replicaListeners: { removed: Record<string, number> }
        }
      ).__replicaListeners
      return { ...stats.removed }
    })
    await second
      .getByRole("region", { name: "Character directory" })
      .getByRole("button", { name: "Wolf", exact: true })
      .click()
    await expect(second.getByTestId("character")).toHaveText("wolf")
    await expect
      .poll(() =>
        second.evaluate(() => {
          const stats = (
            window as typeof window & {
              __replicaListeners: { removed: Record<string, number> }
            }
          ).__replicaListeners
          return stats.removed
        }),
      )
      .toMatchObject({
        focus: expect.any(Number),
        pageshow: expect.any(Number),
        visibilitychange: expect.any(Number),
      })
    const removedAfterSwitch = await second.evaluate(() => {
      const stats = (
        window as typeof window & {
          __replicaListeners: { removed: Record<string, number> }
        }
      ).__replicaListeners
      return { ...stats.removed }
    })
    for (const type of ["focus", "pageshow", "visibilitychange"]) {
      expect(removedAfterSwitch[type] ?? 0).toBeGreaterThan(
        removedBeforeSwitch[type] ?? 0,
      )
    }
  } finally {
    await context.close()
  }
})

const stat = (text: string | null, name: string) => {
  const match = new RegExp(`${name} (\\d+)`).exec(text ?? "")
  return Number(match?.[1])
}

test("same-context tabs update an existing editor without reload", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const a = await openPage(context, server)
    const b = await openPage(context, server)
    await setOffline(a)
    await setOffline(b)

    await b.getByTestId("name").fill("Foxy across tabs")
    await expect(a.getByTestId("name")).toHaveValue("Foxy across tabs")
    // A focused draft is intentionally kept. Blur B so it observes A's update
    // like any other remote value change.
    await b.getByTestId("name").blur()

    await a.getByTestId("name").fill("Foxx across tabs")
    await expect(b.getByTestId("name")).toHaveValue("Foxx across tabs")

    // The reload is a fresh replica over the same durable journal. It must not
    // need the server, and must show both committed local edits.
    await a.reload()
    await expect(a.getByTestId("sync-label")).toHaveText("offline (manual)")
    await expect(a.getByTestId("name")).toHaveValue("Foxx across tabs")
  } finally {
    await context.close()
  }
})

test("same-context Yjs updates preserve the editor and remote imports fan out", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  const remoteContext = await browser.newContext()
  try {
    const a = await openPage(context, server)
    const b = await openPage(context, server)
    await setOffline(a)
    await setOffline(b)

    const aBio = a.getByTestId("bio")
    await aBio.click()
    await aBio.evaluate((element: HTMLTextAreaElement) =>
      element.setSelectionRange(2, 2),
    )
    const before = await a.getByTestId("yjs-stats").textContent()
    const appliedBefore = stat(before, "applied from log")
    const durableBefore = stat(before, "durable")

    await b.getByTestId("bio").click()
    await b.keyboard.press("End")
    await b.keyboard.type(" Same context.")

    await expect(aBio).toHaveValue("A fox with blue eyes. Same context.")
    await expect(aBio).toHaveJSProperty("selectionStart", 2)
    const after = await a.getByTestId("yjs-stats").textContent()
    // Refresh replays into the existing doc; it does not append another local
    // journal entry or echo a new hint.
    expect(stat(after, "durable")).toBe(durableBefore)
    expect(stat(after, "applied from log")).toBeGreaterThan(appliedBefore)

    // A third page in another context is a separate Alice device, not a
    // different peer account. It writes an older entry while offline.
    const old = await openPage(remoteContext, server)
    await setOffline(old)
    await old.getByTestId("name").fill("Old device")

    await goOnline(a)
    await goOnline(b)
    await expect(a.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
    )
    await expect(b.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
    )
    await a.getByTestId("name").fill("New value")
    await expect(b.getByTestId("name")).toHaveValue("New value")
    await a.getByTestId("name").blur()
    await b.getByTestId("name").blur()

    // The older entry imports after both tabs already applied the newer one.
    // It must not regress either tab's scalar.
    await goOnline(old)
    await expect(old.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
    )
    await expect(a.getByTestId("name")).toHaveValue("New value")
    await expect(b.getByTestId("name")).toHaveValue("New value")

    // A newer update from the separate device still fans out to both tabs.
    await old.getByTestId("name").fill("Remote fanout")
    await expect(a.getByTestId("name")).toHaveValue("Remote fanout")
    await expect(b.getByTestId("name")).toHaveValue("Remote fanout")
  } finally {
    await context.close()
    await remoteContext.close()
  }
})
