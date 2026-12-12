import { expect, openAs, test } from "./fixtures.ts"

// Needs the production build (the service worker is disabled in dev):
//   E2E_PROD=1 APP_PORT=3200 pnpm test:e2e offline-shell
test.skip(!process.env.E2E_PROD, "production build only")

test("F (true offline): reload with the network down, edits restored, then synced", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  await expect(alice.locator("html")).toHaveAttribute(
    "data-offline-shell",
    "ready",
  )
  const search = new URL(alice.url()).searchParams
  expect(search.get("search")).toBe("")
  expect(search.get("sort")).toBe("name")
  expect(search.get("direction")).toBe("asc")
  const cachedShell = await alice.evaluate(async () => {
    const response = await caches.match("/")
    return response
      ? { status: response.status, redirected: response.redirected }
      : null
  })
  expect(cachedShell).toEqual({ status: 200, redirected: false })

  await alice.context().setOffline(true)
  await expect(alice.getByTestId("sync-label")).not.toHaveText(
    "connected, no pending uploads",
    {
      timeout: 20_000,
    },
  )
  await alice.getByTestId("name").fill("Offline reload")
  const directory = alice.getByRole("region", { name: "Character directory" })
  await expect(
    directory.getByRole("row", { name: /Offline reload/ }),
  ).toContainText("Local changes pending")
  await alice.getByTestId("bio").click()
  await alice.keyboard.press("End")
  await alice.keyboard.type(" Typed offline.")
  await expect(alice.getByTestId("yjs-stats")).toContainText("in-memory only 0")

  // Application shell comes from the service worker; data from IndexedDB.
  await alice.reload()
  await expect(alice.getByTestId("name")).toHaveValue("Offline reload")
  await expect(alice.getByTestId("bio")).toHaveValue(
    "A fox with blue eyes. Typed offline.",
  )
  await expect(alice.getByTestId("pending")).not.toHaveText("pending: 0")
  const reloadedDirectory = alice.getByRole("region", {
    name: "Character directory",
  })
  await expect(
    reloadedDirectory.getByRole("row", { name: /Offline reload/ }),
  ).toContainText("Local changes pending")

  await alice.context().setOffline(false)
  await expect(bob.getByTestId("name")).toHaveValue("Offline reload", {
    timeout: 30_000,
  })
  await expect(bob.getByTestId("bio")).toHaveValue(
    "A fox with blue eyes. Typed offline.",
  )
  await expect(
    reloadedDirectory.getByRole("row", { name: /Offline reload/ }),
  ).toContainText("—")
})
