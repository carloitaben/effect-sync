import { expect, goOffline, goOnline, openAs, test } from "./fixtures.ts"

test("A: online collaboration", async ({ browser, server }) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  await alice.getByTestId("name").fill("Foxy")
  await expect(bob.getByTestId("name")).toHaveValue("Foxy")
  await bob.getByTestId("status").selectOption("active")
  await expect(alice.getByTestId("status")).toHaveValue("active")
})

test("B + C: offline scalar edits merge per field and converge per field", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  await goOffline(alice)
  await goOffline(bob)
  await alice.getByTestId("name").fill("Alice name")
  await bob.getByTestId("species").fill("Bob species")
  await alice.getByTestId("status").selectOption("active")
  await bob.getByTestId("status").selectOption("retired")
  await expect(alice.getByTestId("pending")).not.toHaveText("pending: 0")
  await goOnline(alice)
  await goOnline(bob)
  for (const page of [alice, bob]) {
    await expect(page.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
    )
    await page.getByTestId("name").blur()
    await expect(page.getByTestId("name")).toHaveValue("Alice name")
    await expect(page.getByTestId("species")).toHaveValue("Bob species")
  }
  // Same field: both replicas pick the same winner (EventRow's larger entry id).
  await expect(alice.getByTestId("status")).toHaveValue(
    await bob.getByTestId("status").inputValue(),
  )
})

test("D: offline text edits merge via Yjs", async ({ browser, server }) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  await expect(alice.getByTestId("bio")).toHaveValue("A fox with blue eyes.")
  await goOffline(alice)
  await goOffline(bob)

  const aliceBio = alice.getByTestId("bio")
  await aliceBio.click()
  await aliceBio.evaluate((el: HTMLTextAreaElement) =>
    el.setSelectionRange(2, 2),
  )
  await alice.keyboard.type("small ")

  const bobBio = bob.getByTestId("bio")
  await bobBio.click()
  await bobBio.evaluate((el: HTMLTextAreaElement) =>
    el.setSelectionRange(11, 15),
  ) // "blue"
  await bob.keyboard.type("green")

  await goOnline(alice)
  await goOnline(bob)
  await expect(aliceBio).toHaveValue("A small fox with green eyes.")
  await expect(bobBio).toHaveValue("A small fox with green eyes.")
})

test("E: overlapping text edits converge deterministically", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  await goOffline(alice)
  await goOffline(bob)
  // Both replace the same word "blue" (chars 11-15).
  for (const [page, word] of [
    [alice, "red"],
    [bob, "grey"],
  ] as const) {
    const bio = page.getByTestId("bio")
    await bio.click()
    await bio.evaluate((el: HTMLTextAreaElement) =>
      el.setSelectionRange(11, 15),
    )
    await page.keyboard.type(word)
  }
  await alice.getByTestId("bio").blur()
  await bob.getByTestId("bio").blur()
  await goOnline(alice)
  await goOnline(bob)
  await expect(alice.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  await expect(bob.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  await expect
    .poll(async () => {
      const [aliceBio, bobBio] = await Promise.all([
        alice.getByTestId("bio").inputValue(),
        bob.getByTestId("bio").inputValue(),
      ])
      return aliceBio === bobBio ? aliceBio : ""
    })
    .toMatch(/^A fox with (redgrey|greyred) eyes\.$/)
  // Convergence, not intent: both words survive, in an order Yjs picks by client id.
  const merged = await alice.getByTestId("bio").inputValue()
  expect(merged).toMatch(/^A fox with (redgrey|greyred) eyes\.$/)
})

test("H: Charlie's viewer controls are read-only; shared state is unchanged", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const charlie = await openAs(browser, server, "charlie")
  await expect(charlie.getByTestId("name")).toBeDisabled()
  await expect(charlie.getByTestId("bio")).toBeDisabled()
  await expect(charlie.getByTestId("status")).toBeDisabled()
  await expect(alice.getByTestId("name")).toHaveValue("Fox")
  expect(
    await (
      await alice.context().request.get(`${server.url}/characters/fox`)
    ).json(),
  ).toMatchObject({ name: "Fox" })
})

test("F: offline reload keeps scalar and text edits, then syncs", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  await goOffline(alice)
  await alice.getByTestId("name").fill("Reloaded")
  await alice.getByTestId("bio").click()
  await alice.keyboard.press("End")
  await alice.keyboard.type(" Persisted.")
  await expect(alice.getByTestId("yjs-stats")).toContainText("in-memory only 0")
  await alice.reload()
  await expect(alice.getByTestId("sync-label")).toHaveText("offline (manual)")
  await expect(alice.getByTestId("name")).toHaveValue("Reloaded")
  await expect(alice.getByTestId("bio")).toHaveValue(
    "A fox with blue eyes. Persisted.",
  )
  await goOnline(alice)
  await expect(bob.getByTestId("name")).toHaveValue("Reloaded")
  await expect(bob.getByTestId("bio")).toHaveValue(
    "A fox with blue eyes. Persisted.",
  )
})

test("G: a fresh browser context reconstructs everything", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  await alice.getByTestId("species").fill("Fennec")
  await alice.getByTestId("backstory").click()
  await alice.keyboard.type("Born in the desert.")
  await expect(alice.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  const fresh = await openAs(browser, server, "bob")
  await expect(fresh.getByTestId("species")).toHaveValue("Fennec")
  await expect(fresh.getByTestId("backstory")).toHaveValue(
    "Born in the desert.",
  )
})

test("J: server restart — existing and fresh clients resync", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  await alice.getByTestId("name").fill("Before restart")
  await expect(alice.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  await server.stop()
  await expect(alice.getByTestId("sync-label")).not.toHaveText(
    "connected, no pending uploads",
  )
  await alice.getByTestId("species").fill("While down")
  await server.start()
  // Same tab, no reload: the socket reconnects by itself and uploads the queued edit.
  await expect(alice.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
    {
      timeout: 30_000,
    },
  )
  const fresh = await openAs(browser, server, "bob")
  await expect(fresh.getByTestId("name")).toHaveValue("Before restart")
  await expect(fresh.getByTestId("species")).toHaveValue("While down")
})

test("real network offline (browser emulation) behaves like the dev toggle", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  await alice.context().setOffline(true)
  await expect(alice.getByTestId("sync-label")).not.toHaveText(
    "connected, no pending uploads",
    {
      timeout: 20_000,
    },
  )
  await alice.getByTestId("name").fill("Network offline edit")
  await alice.context().setOffline(false)
  await expect(bob.getByTestId("name")).toHaveValue("Network offline edit", {
    timeout: 30_000,
  })
})

test("React Strict Mode (dev) keeps one sync socket per account", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  const sockets: Array<string> = []
  page.on("websocket", (ws) => {
    if (ws.url().endsWith("/eventlog")) sockets.push(ws.url())
  })
  await page.goto(`/?server=${encodeURIComponent(server.url)}`)
  await page.getByLabel("Email").fill("alice@example.test")
  await page.getByLabel("Password").fill("Demo-only-password-123!")
  await page.getByRole("button", { name: "Sign in" }).click()
  await expect(page.getByTestId("name")).toHaveValue("Fox")
  await expect(page.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  await page.waitForTimeout(3000)
  expect(sockets).toHaveLength(1)
  // Switching characters replaces the store client but reuses the account socket.
  await page
    .getByRole("region", { name: "Character directory" })
    .getByRole("button", { name: "Wolf", exact: true })
    .click()
  await expect(page.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  await page.waitForTimeout(3000)
  expect(sockets).toHaveLength(1)
})
