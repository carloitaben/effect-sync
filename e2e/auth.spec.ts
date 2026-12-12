import { expect, goOnline, openAs, openInContext, test } from "./fixtures.ts"

test("email/password login rejects invalid credentials and opens an owner session", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const page = await context.newPage()
    await page.goto(`/?server=${encodeURIComponent(server.url)}`)
    await expect(page.getByLabel("Email")).toBeVisible()
    await page.getByLabel("Email").fill("alice@example.test")
    await page.getByLabel("Password").fill("wrong-password")
    await page.getByRole("button", { name: "Sign in" }).click()
    await expect(page.getByRole("alert")).toContainText("401")
    await expect(page.getByTestId("name")).toHaveCount(0)

    await page.getByLabel("Password").fill("Demo-only-password-123!")
    await page.getByRole("button", { name: "Sign in" }).click()
    await expect(page.getByTestId("name")).toHaveValue("Fox")
    await expect(
      page.getByRole("region", { name: "Character access" }),
    ).toBeVisible()
  } finally {
    await context.close()
  }
})

test("owners grant viewer access and viewer controls stay read-only", async ({
  browser,
  server,
}) => {
  const owner = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  try {
    const access = owner.getByRole("region", { name: "Character access" })
    await access.getByLabel("Existing user").selectOption("bob")
    await access.getByLabel("Access role").selectOption("viewer")
    await access.getByRole("button", { name: "Grant/update access" }).click()

    await expect(bob.getByTestId("name")).toBeDisabled({ timeout: 15_000 })
    await expect(bob.getByTestId("bio")).toBeDisabled()
    await expect(bob.getByTestId("status")).toBeDisabled()
    await expect(bob.getByLabel("Email")).toHaveCount(0)

    await access.getByRole("button", { name: "Remove access" }).click()
    const me = await bob.context().request.get(`${server.url}/me`)
    const bobAccess = (await me.json()).access as Array<{
      characterId: string
      role: string
    }>
    expect(bobAccess.some((entry) => entry.characterId === "fox")).toBe(false)
    await bob.reload()
    await expect(bob.getByText(/server role: no access/)).toBeVisible({
      timeout: 15_000,
    })
    await expect(bob.getByTestId("name")).toBeDisabled()
    await expect(bob.getByLabel("Email")).toHaveCount(0)
  } finally {
    await owner.context().close()
    await bob.context().close()
  }
})

test("sign out disables offline, revokes this browser session, and reaches other tabs", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  try {
    const first = await openInContext(context, server, "alice")
    const second = await openInContext(context, server, "alice")

    await context.setOffline(true)
    await expect(first.getByRole("button", { name: "Sign out" })).toBeDisabled()
    await context.setOffline(false)

    await first.getByRole("button", { name: "Sign out" }).click()
    await expect(first.getByLabel("Email")).toBeVisible()
    await expect(second.getByLabel("Email")).toBeVisible()
    await expect(first.getByTestId("name")).toHaveCount(0)
    await expect(second.getByTestId("name")).toHaveCount(0)
  } finally {
    await context.close()
  }
})

test("sign out completes after native sync failure and keeps the local journal", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  let failEventLog = false
  let failedConnections = 0
  const closeActiveSockets: Array<() => void> = []
  await context.routeWebSocket("**/eventlog", (socket) => {
    if (failEventLog) {
      failedConnections += 1
      void socket.close({ code: 1011, reason: "simulated sync failure" })
    } else {
      const serverSocket = socket.connectToServer()
      closeActiveSockets.push(() => {
        void socket.close({ code: 1011, reason: "simulated sync failure" })
        void serverSocket.close({
          code: 1011,
          reason: "simulated sync failure",
        })
      })
    }
  })
  const alice = await openInContext(context, server, "alice")
  try {
    await goOnline(alice)
    await expect(alice.getByTestId("sync-label")).toHaveText("offline (manual)")
    await alice.getByTestId("name").fill("Retained after failed flush")
    await expect(alice.getByTestId("pending")).toContainText("1")
    failEventLog = true
    for (const close of closeActiveSockets.splice(0)) close()

    const logoutStartedAt = Date.now()
    await alice.getByRole("button", { name: "Sign out" }).click()
    await expect(alice.getByLabel("Email")).toBeVisible()
    await expect(alice.getByTestId("name")).toHaveCount(0)
    expect(Date.now() - logoutStartedAt).toBeLessThan(8_000)
    expect(failedConnections).toBeGreaterThan(0)
    const signedOutSession = await alice
      .context()
      .request.get(`${server.url}/api/auth/get-session`)
    expect(signedOutSession.ok()).toBe(true)
    expect(await signedOutSession.json()).toBeNull()

    const verifier = await openAs(browser, server, "bob")
    await expect(verifier.getByTestId("name")).toHaveValue("Fox")
    await verifier.context().close()

    failEventLog = false
    await alice.getByLabel("Email").fill("alice@example.test")
    await alice.getByLabel("Password").fill("Demo-only-password-123!")
    await alice.getByRole("button", { name: "Sign in" }).click()
    await expect(alice.getByTestId("name")).toHaveValue(
      "Retained after failed flush",
    )
    await expect(alice.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
      {
        timeout: 20_000,
      },
    )
  } finally {
    await context.close()
  }
})

test("a shared-cookie account switch never uploads Alice's journal as Bob", async ({
  browser,
  server,
}) => {
  const context = await browser.newContext()
  let failEventLog = false
  let failedConnections = 0
  const closeActiveSockets: Array<() => void> = []
  await context.routeWebSocket("**/eventlog", (socket) => {
    if (failEventLog) {
      failedConnections += 1
      void socket.close({ code: 1011, reason: "simulated sync failure" })
    } else {
      const serverSocket = socket.connectToServer()
      closeActiveSockets.push(() => {
        void socket.close({ code: 1011, reason: "simulated sync failure" })
        void serverSocket.close({
          code: 1011,
          reason: "simulated sync failure",
        })
      })
    }
  })
  try {
    const aliceFirst = await openInContext(context, server, "alice")
    const aliceSecond = await openInContext(context, server, "alice")
    await goOnline(aliceFirst)
    await goOnline(aliceSecond)
    await expect(aliceFirst.getByTestId("sync-label")).toHaveText(
      "offline (manual)",
    )
    await expect(aliceSecond.getByTestId("sync-label")).toHaveText(
      "offline (manual)",
    )
    await aliceFirst.getByTestId("name").fill("Alice's retained journal")
    await expect(aliceFirst.getByTestId("pending")).toContainText("1")
    failEventLog = true
    for (const close of closeActiveSockets.splice(0)) close()
    await aliceFirst.getByRole("button", { name: "Sign out" }).click()
    await expect(aliceFirst.getByLabel("Email")).toBeVisible()
    await expect(aliceSecond.getByLabel("Email")).toBeVisible()
    expect(failedConnections).toBeGreaterThan(0)
    const signedOutSession = await context.request.get(
      `${server.url}/api/auth/get-session`,
    )
    expect(signedOutSession.ok()).toBe(true)
    expect(await signedOutSession.json()).toBeNull()

    failEventLog = false
    await aliceFirst.getByLabel("Email").fill("bob@example.test")
    await aliceFirst.getByLabel("Password").fill("Demo-only-password-123!")
    await aliceFirst.getByRole("button", { name: "Sign in" }).click()
    await expect(aliceFirst.getByText("Account: Bob")).toBeVisible()
    await expect(aliceSecond.getByText("Account: Bob")).toBeVisible()
    await expect(aliceFirst.getByTestId("name")).toHaveValue("Fox")
    await expect(aliceSecond.getByTestId("name")).toHaveValue("Fox")
    await expect(aliceFirst.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
      { timeout: 20_000 },
    )
    await expect(
      aliceFirst
        .context()
        .request.get(`${server.url}/characters/fox`)
        .then((response) => response.json()),
    ).resolves.toMatchObject({ name: "Fox" })

    await aliceFirst.getByRole("button", { name: "Sign out" }).click()
    await expect(aliceSecond.getByLabel("Email")).toBeVisible()
    await aliceFirst.getByLabel("Email").fill("alice@example.test")
    await aliceFirst.getByLabel("Password").fill("Demo-only-password-123!")
    await aliceFirst.getByRole("button", { name: "Sign in" }).click()
    await expect(aliceFirst.getByTestId("name")).toHaveValue(
      "Alice's retained journal",
    )
    await expect(aliceFirst.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
      { timeout: 20_000 },
    )
  } finally {
    await context.close()
  }
})

test("expired sessions keep the journal offline and require the same account before upload", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  try {
    await alice.getByTestId("name").fill("Before expiry")
    await expect(alice.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
    )
    await expect(alice.getByTestId("name")).toHaveValue("Before expiry")

    await alice.evaluate(
      (serverUrl) =>
        fetch(`${serverUrl}/api/auth/sign-out`, {
          method: "POST",
          credentials: "include",
        }),
      server.url,
    )
    await expect(alice.getByLabel("Email")).toHaveValue("alice@example.test")
    await expect(alice.getByTestId("name")).toHaveValue("Before expiry")

    await alice.getByTestId("name").fill("Pending Alice edit")
    await expect(alice.getByTestId("pending")).toContainText("1")

    await alice.getByLabel("Email").fill("bob@example.test")
    await alice.getByLabel("Password").fill("Demo-only-password-123!")
    await alice.getByRole("button", { name: "Sign in" }).click()
    await expect(alice.getByRole("alert")).toContainText("Sign in as alice")
    await expect(alice.getByTestId("name")).toHaveValue("Pending Alice edit")

    await alice.getByLabel("Email").fill("alice@example.test")
    await alice.getByLabel("Password").fill("Demo-only-password-123!")
    await alice.getByRole("button", { name: "Sign in" }).click()
    await expect(alice.getByLabel("Email")).toBeHidden()
    await expect(alice.getByText(/server role: owner/)).toBeVisible()
    await expect(
      alice.getByText(/server role: owner.*session not verified/),
    ).toHaveCount(0)
    await expect(alice.getByTestId("name")).toHaveValue("Pending Alice edit")
    // The retained editor value is visible before auth completes. Alice was
    // online before expiry, so same-account reauth should resume without toggling offline.
    await expect(
      alice.getByRole("button", { name: "Go offline" }),
    ).toBeVisible()
    await expect(alice.getByTestId("sync-label")).toHaveText(
      "connected, no pending uploads",
      {
        timeout: 20_000,
      },
    )

    const bob = await openAs(browser, server, "bob")
    await expect(bob.getByTestId("name")).toHaveValue("Pending Alice edit")
    await bob.context().close()
  } finally {
    await alice.context().close()
  }
})
