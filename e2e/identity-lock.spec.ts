import { expect, test } from "./fixtures.ts"

declare global {
  interface Window {
    __identityLocks: Array<string>
  }
}

test("concurrent same-account first opens share persisted identity and keep both writes", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  await context.addInitScript(() => {
    const names: Array<string> = []
    const request = navigator.locks.request.bind(navigator.locks)
    navigator.locks.request = ((...args: Parameters<typeof request>) => {
      names.push(String(args[0]))
      return request(...args)
    }) as typeof navigator.locks.request
    Object.defineProperty(window, "__identityLocks", { value: names })
  })

  try {
    const pages = await Promise.all([context.newPage(), context.newPage()])
    await Promise.all(
      pages.map((page) =>
        page.goto(`/?server=${encodeURIComponent(server.url)}`),
      ),
    )
    await Promise.all(
      pages.map(async (page) => {
        await page.getByLabel("Email").fill("alice@example.test")
        await page.getByLabel("Password").fill("Demo-only-password-123!")
        await page.getByRole("button", { name: "Sign in" }).click()
        await expect(page.getByTestId("name")).toHaveValue("Fox")
        await expect(page.getByTestId("sync-label")).toHaveText(
          "connected, no pending uploads",
        )
      }),
    )

    const [first, second] = pages
    const identities = await Promise.all(
      pages.map((page) => page.getByTestId("identity").innerText()),
    )
    expect(identities[0]).toBeTruthy()
    expect(identities[0]).toBe(identities[1])

    const locks = await Promise.all(
      pages.map((page) => page.evaluate(() => window.__identityLocks)),
    )
    const expectedLock = "effect-sync:eventlog-identity:alice"
    expect(locks[0]).toContain(expectedLock)
    expect(locks[1]).toContain(expectedLock)

    await first.getByTestId("name").fill("First concurrent tab")
    await second.getByTestId("species").fill("Second concurrent tab")
    await expect(first.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
    )
    await expect(second.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
    )

    const persisted = await first
      .context()
      .request.get(`${server.url}/characters/fox`)
      .then((response) => response.json())
    expect(persisted).toMatchObject({
      name: "First concurrent tab",
      species: "Second concurrent tab",
    })
  } finally {
    await context.close()
  }
})
