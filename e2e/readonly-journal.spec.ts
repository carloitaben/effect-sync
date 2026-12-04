import { expect, test } from "./fixtures.ts"

test("directory journal reads preserve scheduled replica recovery", async ({
  browser,
}) => {
  const userId = `readonly-journal-${crypto.randomUUID()}`
  const characterId = crypto.randomUUID()
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const prepared = await page.evaluate(
    async ({ userId, characterId }) => {
      const probeUrl = "/e2e/readonly-journal-probe.ts"
      const probe = await import(probeUrl)
      return probe.prepareDirectoryRead(userId, characterId)
    },
    { userId, characterId },
  )
  await page.close()
  const secondPage = await context.newPage()
  await secondPage.goto("/")
  const replicaStartup = await secondPage.evaluate(async (database) => {
    const probeUrl = "/e2e/readonly-journal-probe.ts"
    const probe = await import(probeUrl)
    return probe.consumeScheduledDiscard(database)
  }, prepared.database)

  expect(prepared.seedEntries).toBe(1)
  expect(prepared.retainedEntries).toBe(1)
  expect(prepared.markerAfterDirectoryRead).toBe("1")
  expect(replicaStartup.entriesAfterReplicaStartup).toBe(0)
  expect(replicaStartup.markerAfterReplicaStartup).toBeNull()
  await context.close()
})
