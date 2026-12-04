import { expect, openAs, openInContext, test } from "./fixtures.ts"

test("bookmarks persist across reload and device; revoked targets stay private and removable", async ({
  browser,
  server,
}) => {
  const firstDevice = await browser.newContext()
  const secondDevice = await browser.newContext()
  try {
    const alice = await openAs(browser, server, "alice")
    const bob = await openInContext(firstDevice, server, "bob")
    const bobDirectory = bob.getByRole("region", {
      name: "Character directory",
    })
    const saved = bob.getByRole("region", { name: "Saved references" })

    await bobDirectory.getByRole("button", { name: "Bookmark Fox" }).click()
    await expect(
      saved.getByRole("button", { name: "Fox", exact: true }),
    ).toBeVisible()

    await bob.reload()
    await expect(
      bob
        .getByRole("region", { name: "Saved references" })
        .getByRole("button", {
          name: "Fox",
          exact: true,
        }),
    ).toBeVisible()

    const bobOnSecondDevice = await openInContext(secondDevice, server, "bob")
    const secondSaved = bobOnSecondDevice.getByRole("region", {
      name: "Saved references",
    })
    await expect(
      secondSaved.getByRole("button", { name: "Fox", exact: true }),
    ).toBeVisible()

    const access = alice.getByRole("region", { name: "Character access" })
    await access.getByLabel("Existing user").selectOption("bob")
    await access.getByRole("button", { name: "Remove access" }).click()

    for (const page of [bob, bobOnSecondDevice]) {
      const directory = page.getByRole("region", {
        name: "Character directory",
      })
      await directory.getByRole("button", { name: "Refresh" }).click()
      await expect(
        directory.getByRole("button", { name: "Fox", exact: true }),
      ).toHaveCount(0)
      const references = page.getByRole("region", {
        name: "Saved references",
      })
      await expect(references.getByText("Unavailable reference")).toBeVisible()
      const referenceText = (await references.innerText()).toLowerCase()
      expect(referenceText).not.toContain("fox")
      expect(referenceText).not.toContain("bob")
      expect(referenceText).not.toContain("owner")
      expect(referenceText).not.toContain("editor")
      expect(referenceText).not.toContain("viewer")
      expect(referenceText).toContain("remove")
    }

    await bob
      .getByRole("region", { name: "Saved references" })
      .getByRole("button", {
        name: "Remove saved reference unavailable character",
      })
      .click()
    await expect(
      bob
        .getByRole("region", { name: "Saved references" })
        .getByText("No saved references."),
    ).toBeVisible()
  } finally {
    await firstDevice.close()
    await secondDevice.close()
  }
})
