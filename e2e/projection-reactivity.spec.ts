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

const openReactive = async (page: Page, label: string) => {
  await page.goto("/")
  return (await runProbe(page, "openReactiveProbe", label)) as {
    rows: Array<{ id: string; createdAt: number }>
    atomUpdates: number
    storeId: string
    projectionDatabase: string
  }
}

const state = async (page: Page, label: string) =>
  (await runProbe(page, "reactiveStateProbe", label)) as {
    rows: Array<{ id: string; createdAt: number }>
    atomUpdates: number
    tag: string
    status: string
    appliedEntries: number
    journalScans: number
  }

/** Suppress only the projection channel's incoming listener on this page. */
const suppressProjectionHints = (page: Page) =>
  page.addInitScript(() => {
    const Native = window.BroadcastChannel
    class Suppressed extends Native {
      override addEventListener(
        type: string,
        listener: EventListenerOrEventListenerObject | null,
        options?: boolean | AddEventListenerOptions,
      ): void {
        if (
          type === "message" &&
          this.name.startsWith("effect-projection-hints:")
        )
          return
        if (listener !== null) super.addEventListener(type, listener, options)
      }
    }
    window.BroadcastChannel = Suppressed as unknown as typeof BroadcastChannel
  })

test("offline cross-tab bookmark mutation propagates without a server", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const label = `p04-offline-${crypto.randomUUID()}`
  try {
    const a = await context.newPage()
    const openedA = await openReactive(a, label)
    expect(openedA.rows).toEqual([])
    const b = await context.newPage()
    await openReactive(b, label)
    expect((await state(b, label)).rows).toEqual([])

    await context.setOffline(true)
    const mutated = (await runProbe(
      a,
      "reactiveMutateProbe",
      label,
      "fox",
      1,
    )) as {
      rows: Array<{ id: string; createdAt: number }>
      appliedEntries: number
    }
    expect(mutated.rows).toEqual([{ id: "fox", createdAt: 1 }])

    await expect
      .poll(async () => (await state(b, label)).rows)
      .toEqual([{ id: "fox", createdAt: 1 }])
    const afterB = await state(b, label)
    // One tab materialized the journal entry; the receiver only invalidated its
    // own registry and did not reapply it.
    expect(mutated.appliedEntries + afterB.appliedEntries).toBe(1)

    await context.setOffline(false)
    await a.reload()
    const reopened = await openReactive(a, label)
    expect(reopened.rows).toEqual([{ id: "fox", createdAt: 1 }])
  } finally {
    await context.close()
  }
})

test("a missed projection hint recovers on lifecycle recheck without applying", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const label = `p04-missed-${crypto.randomUUID()}`
  try {
    const a = await context.newPage()
    await openReactive(a, label)
    const b = await context.newPage()
    await suppressProjectionHints(b)
    await openReactive(b, label)
    const beforeB = await state(b, label)

    await runProbe(a, "reactiveMutateProbe", label, "bear", 2)
    // The other tab already materialized the shared projection, but this tab
    // received no projection hint and its reconcile is a noop.
    await expect
      .poll(async () => (await state(a, label)).rows)
      .toEqual([{ id: "bear", createdAt: 2 }])
    await new Promise((resolve) => setTimeout(resolve, 150))
    const staleB = await state(b, label)
    expect(staleB.rows).toEqual([])
    expect(staleB.appliedEntries).toBe(beforeB.appliedEntries)
    expect(staleB.atomUpdates).toBe(beforeB.atomUpdates)

    // A focus/pageshow recheck compares durable identity and coarse-invalidates.
    const recovered = (await runProbe(
      b,
      "reactiveRecheckProbe",
      label,
      "bear",
    )) as {
      rows: Array<{ id: string; createdAt: number }>
      atomUpdates: number
      appliedEntries: number
    }
    expect(recovered.rows).toEqual([{ id: "bear", createdAt: 2 }])
    expect(recovered.appliedEntries).toBe(beforeB.appliedEntries)
    expect(recovered.atomUpdates).toBeGreaterThan(beforeB.atomUpdates)
  } finally {
    await context.close()
  }
})

test("a journal committed before materialization is discovered by recheck", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const label = `p04-journal-${crypto.randomUUID()}`
  try {
    const a = await context.newPage()
    await openReactive(a, label)
    const b = await context.newPage()
    await suppressProjectionHints(b)
    await openReactive(b, label)
    const beforeB = await state(b, label)

    // The writer crashed between the durable journal commit and the projection
    // transaction; no journal or projection notification was posted.
    const staged = (await runProbe(
      a,
      "reactiveStageJournalProbe",
      label,
      "wolf",
      3,
    )) as { journalEntries: number }
    expect(staged.journalEntries).toBe(1)
    await new Promise((resolve) => setTimeout(resolve, 150))
    expect((await state(b, label)).rows).toEqual([])

    const recovered = (await runProbe(
      b,
      "reactiveRecheckProbe",
      label,
      "wolf",
    )) as {
      rows: Array<{ id: string; createdAt: number }>
      appliedEntries: number
    }
    expect(recovered.rows).toEqual([{ id: "wolf", createdAt: 3 }])
    expect(recovered.appliedEntries).toBe(beforeB.appliedEntries + 1)
  } finally {
    await context.close()
  }
})

test("a redundant projection hint causes no atom update for an equal result", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const label = `p04-equal-${crypto.randomUUID()}`
  try {
    const a = await context.newPage()
    await openReactive(a, label)
    const b = await context.newPage()
    await openReactive(b, label)
    await runProbe(a, "reactiveMutateProbe", label, "fox", 1)
    await expect
      .poll(async () => (await state(b, label)).rows)
      .toEqual([{ id: "fox", createdAt: 1 }])
    const settled = await state(b, label)

    // A valid keyed invalidation whose rerun produces an equal Map/Date must
    // not notify the mounted subscriber.
    const posted = (await runProbe(a, "reactiveRedundantHintProbe", label)) as {
      posted: number
    }
    expect(posted.posted).toBe(1)
    await new Promise((resolve) => setTimeout(resolve, 200))
    const after = await state(b, label)
    expect(after.rows).toEqual(settled.rows)
    expect(after.atomUpdates).toBe(settled.atomUpdates)

    // A real value change still notifies.
    await runProbe(a, "reactiveMutateProbe", label, "fox", 5)
    await expect
      .poll(async () => (await state(b, label)).rows)
      .toEqual([{ id: "fox", createdAt: 5 }])
    expect((await state(b, label)).atomUpdates).toBeGreaterThan(
      settled.atomUpdates,
    )
  } finally {
    await context.close()
  }
})
