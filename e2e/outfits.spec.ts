import { expect, openInContext, test } from "./fixtures.ts"

test("outfits create, edit, remove across tabs and remote replicas; viewers cannot mutate", async ({
  browser,
  server,
}) => {
  const aliceContext = await browser.newContext()
  const bobContext = await browser.newContext()
  const charlieContext = await browser.newContext()
  const alice = await openInContext(aliceContext, server, "alice")
  const alicePeer = await openInContext(aliceContext, server, "alice")
  const bob = await openInContext(bobContext, server, "bob")
  const charlie = await openInContext(charlieContext, server, "charlie")

  await alice.getByRole("button", { name: "Add outfit" }).click()
  const outfit = alice.locator('input[data-testid^="outfit-"]')
  await expect(outfit).toHaveCount(1)
  const testId = await outfit.getAttribute("data-testid")
  expect(testId).toBeTruthy()
  const peerOutfit = alicePeer.getByTestId(testId!)
  const remoteOutfit = bob.getByTestId(testId!)
  await expect(peerOutfit).toHaveCount(1)
  await expect(remoteOutfit).toHaveCount(1)

  await outfit.fill("Travel clothes")
  await outfit.blur()
  await expect(peerOutfit).toHaveValue("Travel clothes")
  await expect(remoteOutfit).toHaveValue("Travel clothes")
  await expect(charlie.getByTestId(testId!)).toHaveValue("Travel clothes")
  await alice.reload()
  await expect(alice.getByTestId(testId!)).toHaveValue("Travel clothes")
  await expect(charlie.getByTestId(testId!)).toBeDisabled()
  await expect(
    charlie.getByRole("button", { name: "Add outfit" }),
  ).toBeDisabled()
  await expect(
    charlie.getByRole("button", { name: "Remove outfit Travel clothes" }),
  ).toBeDisabled()

  await alice
    .getByRole("button", { name: "Remove outfit Travel clothes" })
    .click()
  await expect(alice.getByText("No outfits yet.")).toBeVisible()
  await expect(alicePeer.getByTestId(testId!)).toHaveCount(0)
  await expect(bob.getByTestId(testId!)).toHaveCount(0)
  await expect(charlie.getByTestId(testId!)).toHaveCount(0)
})
