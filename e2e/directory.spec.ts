import { expect, goOffline, goOnline, openAs, test } from "./fixtures.ts"

test("directory query is URL-backed and preserves the selected character", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const directory = alice.getByRole("region", { name: "Character directory" })
  await expect(
    directory.getByRole("button", { name: "Fox", exact: true }),
  ).toBeVisible()
  await expect(
    directory.getByRole("button", { name: "Wolf", exact: true }),
  ).toBeVisible()

  await directory
    .getByRole("searchbox", { name: "Search name or species" })
    .fill("wolf")
  await expect(
    directory.getByRole("button", { name: "Wolf", exact: true }),
  ).toBeVisible()
  await expect(
    directory.getByRole("button", { name: "Fox", exact: true }),
  ).toHaveCount(0)
  await expect(alice).toHaveURL(/search=wolf/)
  await expect(alice).toHaveURL(/character=fox/)
  await expect(alice).toHaveURL(/server=/)
  await expect(alice.getByTestId("character")).toHaveText("fox")
  await expect(alice.getByTestId("name")).toHaveValue("Fox")
  await expect(alice.getByTestId("name")).toBeEnabled()

  await directory
    .getByRole("combobox", { name: "Status", exact: true })
    .selectOption("active")
  await directory.getByLabel("Sort by").selectOption("species")
  await directory.getByLabel("Order").selectOption("desc")
  await directory.getByLabel("Archive").selectOption("false")
  await expect(alice).toHaveURL(/status=active/)
  await expect(alice).toHaveURL(/sort=species/)
  await expect(alice).toHaveURL(/direction=desc/)
  await expect(alice).toHaveURL(/isArchived=false/)
  await alice.reload()
  await expect(
    directory.getByRole("combobox", { name: "Status", exact: true }),
  ).toHaveValue("active")
  await expect(directory.getByLabel("Sort by")).toHaveValue("species")
  await expect(directory.getByLabel("Order")).toHaveValue("desc")
  await expect(directory.getByLabel("Archive")).toHaveValue("false")
  await alice.goBack()
  await expect(alice).not.toHaveURL(/isArchived=/)
  await alice.goBack()
  await expect(alice).toHaveURL(/direction=asc/)
  await expect(alice.getByTestId("character")).toHaveText("fox")
})

test("directory rebuilds pending local scalar projection after reload", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const directory = alice.getByRole("region", { name: "Character directory" })
  await expect(
    directory.getByRole("button", { name: "Fox", exact: true }),
  ).toBeVisible()
  await expect(directory.getByRole("button", { name: "Refresh" })).toBeEnabled()
  await goOffline(alice)
  await alice.context().setOffline(true)
  await expect(
    directory.getByRole("button", { name: "Refresh" }),
  ).toBeDisabled()
  await expect(alice.getByTestId("name")).toBeEnabled()
  await alice.getByTestId("name").fill("Offline Fox")
  // Pending local fields should project into the directory without a server round-trip.
  await expect(
    directory.getByRole("row", { name: /Offline Fox/ }),
  ).toContainText("Local changes pending")

  await alice.context().setOffline(false)
  await alice.reload()
  const reloadedDirectory = alice.getByRole("region", {
    name: "Character directory",
  })
  await expect(alice.getByTestId("sync-label")).toHaveText("offline (manual)")
  await expect(alice.getByTestId("name")).toHaveValue("Offline Fox")
  await expect(
    reloadedDirectory.getByRole("row", { name: /Offline Fox/ }),
  ).toContainText("Local changes pending")

  await goOnline(alice)
  await expect(alice.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  await expect(
    reloadedDirectory.getByRole("row", { name: /Offline Fox/ }),
  ).toContainText("—")
  expect(
    await (
      await alice.context().request.get(`${server.url}/characters/fox`)
    ).json(),
  ).toMatchObject({ name: "Offline Fox" })
})

test("directory projections are shared with another same-account tab", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const otherTab = await alice.context().newPage()
  await otherTab.goto(`/?server=${encodeURIComponent(server.url)}`)
  await expect(otherTab.getByTestId("name")).toHaveValue("Fox")
  const otherDirectory = otherTab.getByRole("region", {
    name: "Character directory",
  })

  await goOffline(alice)
  await alice.getByTestId("name").fill("Cross-tab projection")
  await expect(
    otherDirectory.getByRole("row", { name: /Cross-tab projection/ }),
  ).toContainText("Local changes pending")

  await goOnline(alice)
  await expect(alice.getByTestId("sync-label")).toHaveText(
    "connected, no pending uploads",
  )
  expect(
    await (
      await alice.context().request.get(`${server.url}/characters/fox`)
    ).json(),
  ).toMatchObject({ name: "Cross-tab projection" })
})

test("access restoration does not clear the character's manual offline intent", async ({
  browser,
  server,
}) => {
  const alice = await openAs(browser, server, "alice")
  const bob = await openAs(browser, server, "bob")
  const access = alice.getByRole("region", { name: "Character access" })
  await access
    .getByLabel("Existing user")
    .selectOption({ label: "Bob (bob@example.test)" })

  await goOffline(bob)
  await bob.getByTestId("name").fill("Bob's offline edit")
  await expect(bob.getByTestId("pending")).not.toHaveText("pending: 0")
  await access.getByRole("button", { name: "Remove access" }).click()
  await bob
    .getByRole("region", { name: "Character directory" })
    .getByRole("button", { name: "Refresh" })
    .click()
  await expect(
    bob
      .getByRole("region", { name: "Character directory" })
      .getByRole("button", { name: "Fox", exact: true }),
  ).toHaveCount(0)
  await expect(bob.getByTestId("name")).toBeDisabled()
  await expect(bob.getByTestId("pending")).not.toHaveText("pending: 0")

  await access.getByLabel("Access role").selectOption("editor")
  await access.getByRole("button", { name: "Grant/update access" }).click()
  await bob
    .getByRole("region", { name: "Character directory" })
    .getByRole("button", { name: "Refresh" })
    .click()
  await expect(
    bob
      .getByRole("region", { name: "Character directory" })
      .getByRole("row", { name: /Bob's offline edit/ }),
  ).toBeVisible()
  await expect(
    bob
      .getByRole("region", { name: "Character directory" })
      .getByRole("row", { name: /Bob's offline edit/ }),
  ).toContainText("Local changes pending")

  await expect(bob.getByTestId("sync-label")).toContainText("offline (manual)")
  await expect(bob.getByTestId("name")).toHaveValue("Bob's offline edit")
  await bob.getByTestId("name").fill("Bob's newer offline edit")
  await expect(bob.getByTestId("pending")).not.toHaveText("pending: 0")
  expect(
    await (
      await alice.context().request.get(`${server.url}/characters/fox`)
    ).json(),
  ).toMatchObject({ name: "Fox" })
})
