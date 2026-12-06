import { expect, test } from "@playwright/test"
import type { Page } from "@playwright/test"

const probeUrl = "/e2e/bookmark-projection-probe.ts"

const isExecutionContextLoss = (error: unknown) =>
  String(error).includes("Execution context was destroyed")

const runProbe = async (page: Page, name: string, ...args: Array<unknown>) => {
  const evaluate = () =>
    page.evaluate(
      async ({ url, name, args }) => {
        const probe = (await import(url)) as Record<
          string,
          (...values: Array<unknown>) => Promise<unknown>
        >
        return probe[name]?.(...args)
      },
      { url: probeUrl, name, args },
    )
  try {
    return await evaluate()
  } catch (error) {
    if (!isExecutionContextLoss(error)) throw error
    await page.goto("/")
    return evaluate()
  }
}

test("durable projection commits after the journal and reopens from progress", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const result = (await runProbe(
    page,
    "runBookmarkProjectionProbe",
    crypto.randomUUID(),
  )) as {
    localRows: Array<{ id: string; createdAt: number }>
    localCounters: { journalEntries: number; appliedEntries: number }
    remoteApplied: number
    patched: Array<number>
    afterRemoveRows: Array<string>
    directRows: number
    reopened: {
      rowCount: number
      dates: Array<boolean>
      journalEntries: number
      appliedEntries: number
    }
    timings: Record<string, number>
  }

  expect(result.localRows).toEqual([{ id: "fox", createdAt: 1 }])
  expect(result.localCounters).toEqual({
    journalEntries: 1,
    appliedEntries: 1,
  })
  expect(result.remoteApplied).toBe(2)

  // Patch (existing read+upsert) and remove ran in the native transaction.
  expect(result.patched).toEqual([10])
  expect(result.afterRemoveRows).toEqual(["fox"])
  expect(result.directRows).toBe(2)

  // Reopening reads progress: rows survive but no handler is re-applied, and
  // the full journal scan is still counted.
  expect(result.reopened.rowCount).toBe(2)
  expect(result.reopened.dates).toEqual([true, true])
  expect(result.reopened.journalEntries).toBe(5)
  expect(result.reopened.appliedEntries).toBe(0)

  for (const value of Object.values(result.timings))
    expect(value).toBeGreaterThanOrEqual(0)

  await context.close()
})

test("a mid-transaction write failure rolls back rows and progress", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const result = (await runProbe(
    page,
    "runBookmarkTransactionFailureProbe",
    crypto.randomUUID(),
  )) as {
    failedStatus: string
    failedRows: Array<string>
    failedProgress: number
    recoveredStatus: string
    recoveredRows: Array<string>
    recoveredProgress: number
  }

  expect(result.failedStatus).toBe("failed")
  expect(result.failedRows).toEqual([])
  expect(result.failedProgress).toBe(0)
  expect(result.recoveredStatus).toBe("ready")
  expect(result.recoveredRows).toEqual(["boom", "ok"])
  expect(result.recoveredProgress).toBe(2)

  await context.close()
})

test("a journal committed before the projection recovers after reload", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  const label = crypto.randomUUID()
  await page.goto("/")

  const staged = (await runProbe(page, "runCrashStageProbe", label)) as {
    journalEntries: number
  }
  expect(staged.journalEntries).toBe(2)

  // Reload the page: no projection state exists, but the journal did commit.
  await page.reload()
  const recovered = (await runProbe(page, "runCrashRecoveryProbe", label)) as {
    rows: Array<{ id: string; createdAt: number }>
    status: string
    appliedEntries: number
    journalScans: number
    ledger: number
    meta: Array<{ binding: string; generation: string; rowCount: number }>
  }

  expect(recovered.status).toBe("ready")
  expect(recovered.rows).toEqual([
    { id: "bear", createdAt: 2 },
    { id: "fox", createdAt: 1 },
  ])
  expect(recovered.appliedEntries).toBe(2)
  expect(recovered.journalScans).toBe(1)
  expect(recovered.ledger).toBe(2)
  expect(recovered.meta).toHaveLength(1)
  expect(recovered.meta[0]?.rowCount).toBe(2)
  expect(recovered.meta[0]?.generation.length).toBeGreaterThan(0)

  await context.close()
})

for (const mode of ["rows", "ledger", "corrupt-ledger"] as const) {
  test(`derived ${mode} damage has explicit status in IndexedDB`, async ({
    browser,
  }) => {
    const context = await browser.newContext()
    const page = await context.newPage()
    await page.goto("/")
    const result = (await runProbe(
      page,
      "runDerivedRebuildProbe",
      crypto.randomUUID(),
      mode,
    )) as {
      mode: string
      rows: Array<{ id: string; createdAt: number }>
      status: string
      reason?: string
      ledger: number
      generationChanged: boolean
      metaRowCount: number
    }

    expect(result.mode).toBe(mode)
    expect(result.rows).toEqual([
      { id: "bear", createdAt: 2 },
      { id: "fox", createdAt: 1 },
    ])
    expect(result.metaRowCount).toBe(2)
    if (mode === "corrupt-ledger") {
      // An unreadable authority witness fails closed and is not cleared.
      expect(result.status).toBe("blocked")
      expect(result.reason).toBe("authorityUnknown")
      expect(result.generationChanged).toBe(false)
      expect(result.ledger).toBe(3)
    } else {
      expect(result.status).toBe("ready")
      expect(result.ledger).toBe(2)
      // Row loss forces a rebuild; a lost ledger is repopulated without
      // changing the identity.
      expect(result.generationChanged).toBe(mode !== "ledger")
    }

    await context.close()
  })
}

test("a P02 version-1 cache upgrades and rebuilds in Chromium", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  const label = crypto.randomUUID()
  await page.goto("/")
  const staged = (await runProbe(page, "runMigrationStageProbe", label)) as {
    journalEntries: number
    legacyRows: number
  }
  expect(staged).toEqual({ journalEntries: 1, legacyRows: 1 })

  // Reload so the version-1 connection is gone before the v2 upgrade.
  await page.reload()
  const result = (await runProbe(page, "runMigrationProbe", label)) as {
    rows: Array<{ id: string; createdAt: number }>
    status: string
    ledger: Array<{ entryId: string; event: string; primaryKey: string }>
    meta: number
  }

  expect(result.status).toBe("ready")
  expect(result.rows).toEqual([{ id: "fox", createdAt: 1 }])
  expect(result.ledger).toHaveLength(1)
  expect(result.ledger[0]?.entryId).not.toBe("legacy-entry")
  expect(result.ledger[0]?.primaryKey).toBe("fox")
  expect(result.meta).toBe(1)

  await context.close()
})
