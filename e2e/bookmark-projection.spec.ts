import { expect, test } from "@playwright/test"
import type { Page } from "@playwright/test"

const probeUrl = "/e2e/bookmark-projection-probe.ts"

const isExecutionContextLoss = (error: unknown) =>
  String(error).includes("Execution context was destroyed")

const runProbe = async (page: Page, name: string, label: string) => {
  const evaluate = () =>
    page.evaluate(
      async ({ url, name, label }) => {
        const probe = (await import(url)) as Record<
          string,
          (value: string) => Promise<unknown>
        >
        return probe[name]?.(label)
      },
      { url: probeUrl, name, label },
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
