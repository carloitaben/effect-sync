import { expect, openAs, test } from "./fixtures.ts"

const isDirectoryRequest = (request: { url(): string; method(): string }) => {
  const url = new URL(request.url())
  return request.method() === "GET" && url.pathname === "/directory"
}

test("directory runtime follows visibility and online events, then stops on logout", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const context = alice.context()
  const directory = alice.getByRole("region", { name: "Character directory" })
  await expect(alice.getByLabel("Email")).toHaveCount(0)
  await expect(
    directory.getByRole("button", { name: "Fox", exact: true }),
  ).toBeVisible()

  await alice.getByRole("button", { name: "Go offline", exact: true }).click()
  await expect(alice.getByTestId("sync-label")).toHaveText("offline (manual)")
  await alice.waitForLoadState("networkidle")

  const directoryRequests: string[] = []
  alice.on("request", (request) => {
    if (isDirectoryRequest(request)) directoryRequests.push(request.url())
  })
  await expect(directory.getByRole("button", { name: "Refresh" })).toBeEnabled()
  const initialCount = directoryRequests.length

  await alice.evaluate(() => {
    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      get: () => "hidden",
    })
    Object.defineProperty(document, "hidden", {
      configurable: true,
      get: () => true,
    })
    document.dispatchEvent(new Event("visibilitychange"))
  })
  await alice.waitForTimeout(750)
  expect(directoryRequests).toHaveLength(initialCount)

  const visibleRefresh = alice.waitForResponse(
    (response) => isDirectoryRequest(response.request()),
    { timeout: 5_000 },
  )
  await alice.evaluate(() => {
    Object.defineProperty(document, "visibilityState", {
      configurable: true,
      get: () => "visible",
    })
    Object.defineProperty(document, "hidden", {
      configurable: true,
      get: () => false,
    })
    document.dispatchEvent(new Event("visibilitychange"))
  })
  const visibleResponse = await visibleRefresh
  expect(visibleResponse.status()).toBe(200)
  expect(await visibleResponse.json()).toMatchObject({
    _tag: "Snapshot",
    userId: "alice",
  })

  const beforeBrowserOffline = directoryRequests.length
  await context.setOffline(true)
  await expect.poll(() => alice.evaluate(() => navigator.onLine)).toBe(false)
  await alice.waitForTimeout(750)
  expect(directoryRequests).toHaveLength(beforeBrowserOffline)
  const onlineRefresh = alice.waitForResponse(
    (response) => isDirectoryRequest(response.request()),
    { timeout: 5_000 },
  )
  await context.setOffline(false)
  const onlineResponse = await onlineRefresh
  expect(onlineResponse.status()).toBe(200)
  expect(await onlineResponse.json()).toMatchObject({
    _tag: "Snapshot",
    userId: "alice",
  })

  await alice.getByRole("button", { name: "Sign out", exact: true }).click()
  await expect(alice.getByLabel("Email")).toBeVisible()
  // The account atom registry has a 400ms idle TTL before disposing scoped runtimes.
  await alice.waitForTimeout(600)
  const requestsAfterLogout = directoryRequests.length
  await alice.evaluate(() => {
    document.dispatchEvent(new Event("visibilitychange"))
    window.dispatchEvent(new Event("online"))
  })
  await alice.waitForTimeout(750)
  expect(directoryRequests).toHaveLength(requestsAfterLogout)
})
