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
  // Keep the directory reader tab open: closing a page releases its
  // IndexedDB connections asynchronously, which can transiently block the
  // startup discard in the second tab for reasons unrelated to the contract.
  const secondPage = await context.newPage()
  await secondPage.goto("/")
  const replicaStartup = await secondPage.evaluate(async (logicalDatabase) => {
    const probeUrl = "/e2e/readonly-journal-probe.ts"
    const probe = await import(probeUrl)
    return probe.consumeScheduledDiscard(logicalDatabase)
  }, prepared.logicalDatabase)

  // The seeded row must live in the active physical generation, not the logical name.
  expect(prepared.seedEntries).toBe(1)
  expect(prepared.retainedEntries).toBe(1)
  expect(prepared.databasesAfterSeed).toContain(prepared.physicalDatabase)
  expect(prepared.physicalDatabase).not.toBe(prepared.logicalDatabase)

  // Read-only directory access must not consume the scheduled discard.
  expect(prepared.markerAfterDirectoryRead).toBe("1")

  // Startup enacts the discard against the same physical database that holds the seed.
  expect(replicaStartup.leaseDatabase).toBe(prepared.physicalDatabase)
  expect(replicaStartup.startupDatabase).toBe(prepared.physicalDatabase)
  expect(replicaStartup.databasesBeforeStartup).toContain(
    prepared.physicalDatabase,
  )
  expect(replicaStartup.entriesBeforeStartup).toBe(1)
  expect(replicaStartup.entriesAfterReplicaStartup).toBe(0)
  // Re-reading the physical generation directly proves the seed was deleted,
  // not merely hidden behind a read of a different (logical) database.
  expect(replicaStartup.entriesAfterStartupPhysical).toBe(0)
  expect(replicaStartup.markerAfterReplicaStartup).toBeNull()
  await context.close()
})
