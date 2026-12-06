import { expect, test } from "@playwright/test"
import type { Page } from "@playwright/test"

const probeUrl = "/e2e/effect-indexeddb-probe.ts"

const databaseName = (label: string) =>
  `p01-browser-${label}-${crypto.randomUUID()}`

const openProbePage = async (page: Page) => {
  await page.goto("/")
  return page
}

const evalProbe = (page: Page, name: string, argument?: unknown) =>
  page.evaluate(
    async ({ url, name, argument }) => {
      const probe = (await import(url)) as Record<
        string,
        (value?: unknown) => Promise<unknown>
      >
      return probe[name]?.(argument)
    },
    { url: probeUrl, name, argument },
  )

// Vite can reload the page when it optimizes a newly imported dependency for
// the first time. Retry once on the fresh execution context.
const isExecutionContextLoss = (error: unknown) =>
  String(error).includes("Execution context was destroyed")

const callProbe = async (page: Page, name: string, argument?: unknown) => {
  try {
    return await evalProbe(page, name, argument)
  } catch (error) {
    if (!isExecutionContextLoss(error)) throw error
    await page.goto("/")
    return evalProbe(page, name, argument)
  }
}

// Stateful database probes must not retry against a partially created database.
const callDatabaseProbe = async (page: Page, name: string, label: string) => {
  const database = databaseName(label)
  try {
    return await evalProbe(page, name, database)
  } catch (error) {
    if (!isExecutionContextLoss(error)) throw error
    await page.goto("/")
    return evalProbe(page, name, databaseName(`${label}-retry`))
  }
}

test("native table, index, range, pagination, and delete capabilities", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  const result = (await callDatabaseProbe(page, "queryProbe", "query")) as {
    stores: Array<string>
    indexes: Array<string>
    byKey: Array<string>
    byOwner: Array<string>
    compound: Array<string>
    page: Array<string>
    first: string
    count: number
    remaining: Array<string>
  }

  expect(result.stores).toEqual(["meta", "notes"])
  expect(result.indexes).toEqual(["byOwner", "byOwnerRank"])
  expect(result.byKey).toEqual(["a", "b", "c", "d"])
  expect(result.byOwner).toEqual(["c", "d"])
  expect(result.compound).toEqual(["a", "b"])
  expect(result.page).toEqual(["b", "c"])
  expect(result.first).toBe("a")
  expect(result.count).toBe(2)
  // limit(1) deletes only the first row matching the indexed equals.
  expect(result.remaining).toEqual(["a", "b", "d"])
  await context.close()
})

test("multi-store rollback, commit, invalidation-before-complete, and interruption after commit", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  const result = (await callDatabaseProbe(
    page,
    "transactionProbe",
    "transaction",
  )) as {
    events: Array<string>
    failed: string
    afterRollback: Array<string>
    metaAfterRollback: Array<string>
    afterCommit: Array<string>
    meta: Array<string>
  }

  expect(result.events).toEqual([
    "invalidated",
    "mutation-resolved",
    "complete",
  ])
  expect(result.failed).toBe("Failure")
  expect(result.afterRollback).toEqual(["invalidation"])
  expect(result.metaAfterRollback).toEqual([])
  expect(result.afterCommit).toEqual([
    "committed",
    "interrupted-after-commit",
    "invalidation",
  ])
  expect(result.meta).toEqual(["state"])
  await context.close()
})

test("an async gap commits partway and the next write is a defect", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  const result = (await callDatabaseProbe(
    page,
    "asyncGapProbe",
    "async-gap",
  )) as {
    timedOut: boolean
    failure: { died: boolean }
    notes: Array<string>
  }

  expect(result.timedOut).toBe(false)
  expect(result.failure.died).toBe(true)
  expect(result.notes).toEqual(["before-gap"])
  await context.close()
})

test("nested withTransaction does not reuse the outer transaction and hangs", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  try {
    expect(
      await callDatabaseProbe(page, "startNestedTransactionProbe", "nested"),
    ).toBe(true)

    await expect
      .poll(
        async () =>
          (await callProbe(page, "readNestedTransactionProbe")) as {
            markerBeforeOuter: boolean
            outerBody: boolean
            innerBody: boolean
            returned: boolean
            error: string | null
          },
        { timeout: 2_000 },
      )
      .toMatchObject({
        markerBeforeOuter: true,
        outerBody: true,
        innerBody: true,
        returned: false,
        error: null,
      })

    await page.waitForTimeout(200)
    const markers = (await callProbe(page, "readNestedTransactionProbe")) as {
      returned: boolean
      error: string | null
    }
    expect(markers.error).toBeNull()
    expect(markers.returned).toBe(false)
  } finally {
    await page.close().catch(() => undefined)
    await context.close()
  }
})

test("suspension after the last request never completes the withTransaction wrapper", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  try {
    expect(
      await callDatabaseProbe(
        page,
        "startPostRequestSuspensionProbe",
        "post-request-hang",
      ),
    ).toBe(true)

    await expect
      .poll(
        async () =>
          (await callProbe(page, "readPostRequestSuspensionProbe")) as {
            entered: boolean
            writeCompleted: boolean
            bodyCompleted: boolean
            returned: boolean
            error: string | null
          },
        { timeout: 2_000 },
      )
      .toMatchObject({
        entered: true,
        writeCompleted: true,
        bodyCompleted: true,
        returned: false,
        error: null,
      })

    await page.waitForTimeout(200)
    const markers = (await callProbe(
      page,
      "readPostRequestSuspensionProbe",
    )) as { returned: boolean; error: string | null }
    expect(markers.error).toBeNull()
    expect(markers.returned).toBe(false)
  } finally {
    await page.close().catch(() => undefined)
    await context.close()
  }
})

test("rebuild resets rows and reopens at the migration version", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  const result = (await callDatabaseProbe(page, "rebuildProbe", "rebuild")) as {
    rows: Array<string>
    version: number
  }

  expect(result.rows).toEqual([])
  expect(result.version).toBe(1)
  await context.close()
})

test("a released connection allows a later version to upgrade in place", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  const result = (await callDatabaseProbe(page, "upgradeProbe", "upgrade")) as {
    rows: Array<string>
    stores: Array<string>
    version: number
  }

  expect(result.rows).toEqual(["before-upgrade"])
  expect(result.stores).toEqual(["extra", "meta", "notes"])
  expect(result.version).toBe(2)
  await context.close()
})

test("an open connection without a versionchange handler blocks upgrade", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  const result = (await callDatabaseProbe(
    page,
    "blockedUpgradeProbe",
    "blocked-upgrade",
  )) as { result: string }

  expect(result.result).toBe("blocked")
  await context.close()
})

test("rebuild deletion is blocked with no onblocked handler", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  const result = (await callDatabaseProbe(
    page,
    "blockedRebuildProbe",
    "blocked-rebuild",
  )) as { timedOut: boolean }

  expect(result.timedOut).toBe(true)
  await context.close()
})

test("first-party BroadcastChannel hint reaches same-tab JournalReplay", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await openProbePage(await context.newPage())
  const received = await callDatabaseProbe(
    page,
    "sameTabHintProbe",
    "same-tab-hint",
  )
  expect(received).toBe(true)
  await context.close()
})

test("Reactivity registries are per page; no native cross-tab delivery", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const first = await openProbePage(await context.newPage())
  const second = await openProbePage(await context.newPage())

  expect(await callProbe(first, "installReactivityProbe")).toBe(true)
  expect(await callProbe(second, "installReactivityProbe")).toBe(true)

  expect(await callProbe(first, "invalidateReactivityProbe")).toBe(1)
  await first.waitForTimeout(100)
  expect(await callProbe(second, "readReactivityProbe")).toBe(0)

  expect(await callProbe(second, "invalidateReactivityProbe")).toBe(1)
  expect(await callProbe(first, "readReactivityProbe")).toBe(1)

  await context.close()
})
