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

// ---------------------------------------------------------------------------
// P03b: cross-tab coordination, fence-first reset, and the pre-commit gate.
// ---------------------------------------------------------------------------

type ProbeRead = {
  status: string
  reason?: string
  phase?: string
  rows: Array<{ id: string; createdAt: number }>
  readBlocked: boolean
  journalEntries: number
  ledger: number
  reset: Array<{ phase: string; token: string; binding: string }>
  meta: Array<{ generation: string; rowCount: number }>
}

test("two pages materialize one journal without lost ledger or stale overwrite", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const pageA = await context.newPage()
  const pageB = await context.newPage()
  await pageA.goto("/")
  await pageB.goto("/")
  const label = crypto.randomUUID()
  const journalDatabase = `p03b-journal-${label}`

  // Journal committed before either projection opens: both tabs discover the
  // same work and materialize it concurrently.
  await runProbe(pageA, "writeJournalOnlyProbe", journalDatabase, "fox", 1)
  await Promise.all([
    runProbe(pageA, "openProbeSession", label),
    runProbe(pageB, "openProbeSession", label),
  ])
  const [firstA, firstB] = (await Promise.all([
    runProbe(pageA, "readProbeSession", label),
    runProbe(pageB, "readProbeSession", label),
  ])) as [ProbeRead, ProbeRead]
  expect(firstA.status).toBe("ready")
  expect(firstB.status).toBe("ready")
  expect(firstA.rows).toEqual([{ id: "fox", createdAt: 1 }])
  expect(firstB.rows).toEqual(firstA.rows)
  expect(firstA.ledger).toBe(1)
  expect(firstB.ledger).toBe(1)

  // Concurrent writes from both tabs: CAS keeps one committed history.
  await Promise.all([
    ...Array.from({ length: 4 }, (_, index) =>
      runProbe(pageA, "writeProbeEntry", label, `a${index}`, index + 10),
    ),
    ...Array.from({ length: 4 }, (_, index) =>
      runProbe(pageB, "writeProbeEntry", label, `b${index}`, index + 20),
    ),
  ])
  await Promise.all([
    runProbe(pageA, "reconcileProbeSession", label),
    runProbe(pageB, "reconcileProbeSession", label),
  ])
  const [afterA, afterB] = (await Promise.all([
    runProbe(pageA, "readProbeSession", label),
    runProbe(pageB, "readProbeSession", label),
  ])) as [ProbeRead, ProbeRead]
  expect(afterA.rows).toHaveLength(9)
  expect(afterA.rows).toEqual(afterB.rows)
  expect(afterA.ledger).toBe(9)
  expect(afterB.ledger).toBe(9)

  // Last durable entry wins by native entry-id order; both tabs agree.
  await runProbe(pageA, "writeProbeEntry", label, "shared", 60)
  await runProbe(pageB, "writeProbeEntry", label, "shared", 5)
  await Promise.all([
    runProbe(pageA, "reconcileProbeSession", label),
    runProbe(pageB, "reconcileProbeSession", label),
  ])
  const [conflictA, conflictB] = (await Promise.all([
    runProbe(pageA, "readProbeSession", label),
    runProbe(pageB, "readProbeSession", label),
  ])) as [ProbeRead, ProbeRead]
  expect(conflictA.rows.filter((row) => row.id === "shared")).toEqual([
    { id: "shared", createdAt: 5 },
  ])
  expect(conflictB.rows).toEqual(conflictA.rows)
  expect(conflictA.ledger).toBe(11)

  await Promise.all([
    runProbe(pageA, "closeProbeSession", label),
    runProbe(pageB, "closeProbeSession", label),
  ])
  await context.close()
})

test("reset with another owner keeps phase and marker, blocks both tabs, and delete fails surfaced", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const pageA = await context.newPage()
  const pageB = await context.newPage()
  await pageA.goto("/")
  await pageB.goto("/")
  const label = crypto.randomUUID()
  await Promise.all([
    runProbe(pageA, "openProbeSession", label),
    runProbe(pageB, "openProbeSession", label),
  ])
  await runProbe(pageA, "writeProbeEntry", label, "fox", 1)
  await runProbe(pageB, "reconcileProbeSession", label)

  const reset = (await runProbe(pageA, "resetProbeSession", label)) as {
    outcome: { _tag: string; phase: string } | null
    errorTag?: string
    marker: boolean
  }
  expect(reset.outcome).toEqual({ _tag: "pending", phase: "requested" })
  expect(reset.marker).toBe(true)

  await runProbe(pageB, "reconcileProbeSession", label)
  const [blockedA, blockedB] = (await Promise.all([
    runProbe(pageA, "readProbeSession", label),
    runProbe(pageB, "readProbeSession", label),
  ])) as [ProbeRead, ProbeRead]
  for (const blocked of [blockedA, blockedB]) {
    expect(blocked.status).toBe("blocked")
    expect(blocked.reason).toBe("resetPending")
    expect(blocked.phase).toBe("requested")
    expect(blocked.readBlocked).toBe(true)
    expect(blocked.rows).toEqual([])
    expect(blocked.reset).toHaveLength(1)
    expect(blocked.reset[0]?.phase).toBe("requested")
  }

  // The live journal owner blocks the delete; the pending intent survives.
  const blockedDelete = (await runProbe(
    pageA,
    "consumeDiscardProbe",
    label,
  )) as { ok: boolean; error?: string; marker: boolean }
  expect(blockedDelete.ok).toBe(false)
  expect(blockedDelete.marker).toBe(true)
  const marked = (await runProbe(pageA, "markerProbe", label)) as {
    marker: boolean
  }
  expect(marked.marker).toBe(true)

  // Closing every owner lets the existing consumer finish and the projection
  // complete from the new journal.
  await Promise.all([
    runProbe(pageA, "closeProbeSession", label),
    runProbe(pageB, "closeProbeSession", label),
  ])
  const consumed = (await runProbe(pageA, "consumeDiscardProbe", label)) as {
    ok: boolean
  }
  expect(consumed.ok).toBe(true)
  const cleared = (await runProbe(pageA, "markerProbe", label)) as {
    marker: boolean
    checkpoint: boolean
  }
  expect(cleared.marker).toBe(false)
  expect(cleared.checkpoint).toBe(false)

  await runProbe(pageA, "openProbeSession", label)
  const completed = (await runProbe(
    pageA,
    "readProbeSession",
    label,
  )) as ProbeRead
  expect(completed.status).toBe("ready")
  expect(completed.rows).toEqual([])
  expect(completed.reset).toEqual([])
  expect(completed.ledger).toBe(0)

  await runProbe(pageA, "writeProbeEntry", label, "bear", 2)
  const reimported = (await runProbe(
    pageA,
    "readProbeSession",
    label,
  )) as ProbeRead
  expect(reimported.rows).toEqual([{ id: "bear", createdAt: 2 }])
  await runProbe(pageA, "closeProbeSession", label)
  await context.close()
})

test("two pages complete one requested reset without a double rebuild", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const pageA = await context.newPage()
  const pageB = await context.newPage()
  await pageA.goto("/")
  await pageB.goto("/")
  const label = crypto.randomUUID()
  await Promise.all([
    runProbe(pageA, "openProbeSession", label),
    runProbe(pageB, "openProbeSession", label),
  ])
  await runProbe(pageA, "writeProbeEntry", label, "fox", 1)
  await runProbe(pageB, "reconcileProbeSession", label)

  const reset = (await runProbe(pageA, "resetProbeSession", label)) as {
    outcome: { _tag: string; phase: string } | null
  }
  expect(reset.outcome).toEqual({ _tag: "pending", phase: "requested" })
  await runProbe(pageB, "reconcileProbeSession", label)

  // Test-only external marker clear: the unsupported tampering boundary still
  // degrades to a safe rebuild from the current journal, and two concurrent
  // completions must CAS to one rebuild.
  await runProbe(pageA, "clearMarkerProbe", label)
  await Promise.all([
    runProbe(pageA, "reconcileProbeSession", label),
    runProbe(pageB, "reconcileProbeSession", label),
  ])
  const [a, b] = (await Promise.all([
    runProbe(pageA, "readProbeSession", label),
    runProbe(pageB, "readProbeSession", label),
  ])) as [ProbeRead, ProbeRead]
  for (const read of [a, b]) {
    expect(read.status).toBe("ready")
    expect(read.reset).toEqual([])
    expect(read.rows).toEqual([{ id: "fox", createdAt: 1 }])
    expect(read.ledger).toBe(1)
  }
  expect(a.meta[0]?.generation).toBe(b.meta[0]?.generation)

  await Promise.all([
    runProbe(pageA, "closeProbeSession", label),
    runProbe(pageB, "closeProbeSession", label),
  ])
  await context.close()
})

test("a pending reset rejects live local mutations before the journal and resumes", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const label = crypto.randomUUID()
  const opened = (await runProbe(page, "openReplicaProbe", label)) as {
    journalDatabase: string
    projectionDatabase: string
  }
  expect(opened.journalDatabase).toContain(label)

  const first = (await runProbe(
    page,
    "replicaMutateProbe",
    label,
    "fox",
    1,
  )) as {
    rows: Array<{ id: string; createdAt: number }>
    journalEntries: number
  }
  expect(first.rows).toEqual([{ id: "fox", createdAt: 1 }])
  expect(first.journalEntries).toBe(1)

  const reset = (await runProbe(page, "replicaResetProbe", label)) as {
    outcome: { _tag: string; phase: string } | null
    status: string
    reason?: string
  }
  expect(reset.outcome).toEqual({ _tag: "pending", phase: "requested" })
  expect(reset.status).toBe("blocked")
  expect(reset.reason).toBe("resetPending")

  const pendingMutation = (await runProbe(
    page,
    "replicaPendingMutationProbe",
    label,
    "bear",
  )) as {
    mutationFailed: boolean
    defectTag?: string
    before: number
    after: number
  }
  expect(pendingMutation.mutationFailed).toBe(true)
  expect(pendingMutation.defectTag).toBe("ProjectionResetPending")
  expect(pendingMutation.before).toBe(1)
  expect(pendingMutation.after).toBe(1)

  const blockedRead = (await runProbe(page, "replicaReadProbe", label)) as {
    blocked: boolean
    rows: Array<{ id: string; createdAt: number }>
    reason?: string
  }
  expect(blockedRead.blocked).toBe(true)
  expect(blockedRead.rows).toEqual([])
  expect(blockedRead.reason).toBe("resetPending")

  // The delete is blocked while this page still owns the journal.
  const blockedDelete = (await runProbe(
    page,
    "consumeDiscardProbe",
    label,
  )) as { ok: boolean; marker: boolean }
  expect(blockedDelete.ok).toBe(false)
  expect(blockedDelete.marker).toBe(true)

  const resumed = (await runProbe(page, "replicaResumeProbe", label)) as {
    closed: boolean
    consumed: { ok: boolean; marker: boolean; checkpoint: boolean }
    reopened: { status: string; rows: Array<{ id: string; createdAt: number }> }
  }
  expect(resumed.closed).toBe(true)
  expect(resumed.consumed.ok).toBe(true)
  expect(resumed.consumed.marker).toBe(false)
  expect(resumed.consumed.checkpoint).toBe(false)
  expect(resumed.reopened.status).toBe("ready")
  // Old rows never reappear; the reset journal starts empty.
  expect(resumed.reopened.rows).toEqual([])

  const after = (await runProbe(
    page,
    "replicaMutateProbe",
    label,
    "bear",
    2,
  )) as {
    rows: Array<{ id: string; createdAt: number }>
  }
  expect(after.rows).toEqual([{ id: "bear", createdAt: 2 }])
  await runProbe(page, "closeReplicaProbe", label)
  await context.close()
})

test("resource-scoped journal locks do not disrupt an independent resource", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const label = crypto.randomUUID()
  // Independent resources: distinct journal databases and locks. A reset of
  // one resource must not block the other resource's lock.
  await Promise.all([
    runProbe(
      page,
      "openProbeSessionScoped",
      `${label}-a`,
      `p03b-resource-journal-${label}-a`,
      `p03b-resource-projection-${label}-a`,
      `bookmarks:resource-a-${label}`,
    ),
    runProbe(
      page,
      "openProbeSessionScoped",
      `${label}-b`,
      `p03b-resource-journal-${label}-b`,
      `p03b-resource-projection-${label}-b`,
      `bookmarks:resource-b-${label}`,
    ),
  ])
  await runProbe(page, "writeProbeEntry", `${label}-a`, "fox", 1)
  await runProbe(page, "writeProbeEntry", `${label}-b`, "bear", 2)

  const reset = (await runProbe(page, "resetProbeSession", `${label}-a`)) as {
    outcome: { _tag: string } | null
  }
  expect(reset.outcome?._tag).toBe("pending")

  // Resource b keeps materializing and reading while resource a is fenced.
  await runProbe(page, "writeProbeEntry", `${label}-b`, "wolf", 3)
  const readB = (await runProbe(
    page,
    "readProbeSession",
    `${label}-b`,
  )) as ProbeRead
  expect(readB.status).toBe("ready")
  expect(readB.rows).toEqual([
    { id: "bear", createdAt: 2 },
    { id: "wolf", createdAt: 3 },
  ])

  const readA = (await runProbe(
    page,
    "readProbeSession",
    `${label}-a`,
  )) as ProbeRead
  expect(readA.status).toBe("blocked")
  expect(readA.reason).toBe("resetPending")

  await Promise.all([
    runProbe(page, "closeProbeSession", `${label}-a`),
    runProbe(page, "closeProbeSession", `${label}-b`),
  ])
  await context.close()
})

test("a P03a v2 database upgrades to the namespaced account schema and rebuilds derived rows", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  const label = crypto.randomUUID()
  await page.goto("/")
  const staged = (await runProbe(page, "runV2StageProbe", label)) as {
    journalEntries: number
    database: string
  }
  expect(staged.journalEntries).toBe(1)

  // Reload so the v2 connection is gone before the v4 upgrade.
  await page.reload()
  const upgraded = (await runProbe(page, "runV2UpgradeProbe", label)) as {
    rows: Array<{ id: string; createdAt: number }>
    status: string
    appliedEntries: number
    generation: string
    ledger: number
    reset: number
  }
  expect(upgraded.status).toBe("ready")
  expect(upgraded.rows).toEqual([{ id: "fox", createdAt: 1 }])
  // The namespaced key requires a new store, so derived rows rebuild from the
  // readable durable journal with a fresh generation. Content version stays 2.
  expect(upgraded.appliedEntries).toBe(1)
  expect(upgraded.generation).not.toBe("v2-generation")
  expect(upgraded.ledger).toBe(1)
  expect(upgraded.reset).toBe(0)

  await context.close()
})

// ---------------------------------------------------------------------------
// P03c: account owner lifecycle and same-table per-resource isolation.
// ---------------------------------------------------------------------------

test("two independent resources sharing one physical row table stay isolated", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const result = (await runProbe(
    page,
    "runIsolationProbe",
    crypto.randomUUID(),
  )) as {
    afterRebuild: { a: Array<string>; b: Array<string> }
    resetOutcome: { _tag: string; phase: string } | null
    fencedA: string
    resetRowsA: Array<string>
    resetRowsB: Array<string>
    bAfter: Array<string>
    bStatus: string
    databasePresent: boolean
  }
  expect(result.afterRebuild.a).toEqual(["fox"])
  expect(result.afterRebuild.b).toEqual(["bear"])
  expect(result.resetOutcome).toEqual({ _tag: "pending", phase: "requested" })
  expect(result.fencedA).toBe("ProjectionBlocked")
  expect(result.resetRowsA).toEqual([])
  expect(result.resetRowsB).toEqual(["bear"])
  expect(result.bAfter).toEqual(["bear", "wolf"])
  expect(result.bStatus).toBe("ready")
  // Data-level rebuild/reset does not delete the native database.
  expect(result.databasePresent).toBe(true)
  await context.close()
})

test("a live version change fences reads and stale code reports reload required", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const label = crypto.randomUUID()
  const opened = (await runProbe(page, "openLifecycleProbe", label)) as {
    status: string
    session: string
    rows: Array<string>
  }
  expect(opened).toEqual({ status: "ready", session: "Open", rows: ["fox"] })

  // A newer deployed version upgrades the same physical database.
  const upgraded = (await runProbe(
    page,
    "openHigherLifecycleProbe",
    label,
    5,
  )) as {
    ok: boolean
    session: string
  }
  expect(upgraded.ok).toBe(true)

  const fenced = (await runProbe(page, "lifecycleStateProbe", label)) as {
    status: string
    reason?: string
    newVersion?: number | null
    session: string
    readTag: string
    rows: Array<{ id: string }>
  }
  expect(fenced.status).toBe("reloadRequired")
  expect(fenced.reason).toBe("VersionChange")
  expect(fenced.newVersion).toBe(5)
  expect(fenced.session).toBe("ReloadRequired")
  expect(fenced.readTag).toBe("ProjectionSessionError")
  expect(fenced.rows).toEqual([])

  // This tab still has the old code after reload: no silent fallback.
  await page.reload()
  const stale = (await runProbe(page, "openLifecycleProbe", label)) as {
    status: string
    session: string
  }
  expect(stale.status).toBe("reloadRequired")
  expect(stale.session).toBe("ReloadRequired")
  const staleState = (await runProbe(page, "lifecycleStateProbe", label)) as {
    reason?: string
    readTag: string
  }
  expect(staleState.reason).toBe("VersionTooNew")
  expect(staleState.readTag).toBe("ProjectionSessionError")

  await runProbe(page, "closeLifecycleProbe", label)
  await context.close()
})

test("a blocked upgrade fails visibly and its late connection does not block cleanup", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const pageA = await context.newPage()
  const pageB = await context.newPage()
  await pageA.goto("/")
  await pageB.goto("/")
  const label = crypto.randomUUID()
  // Older deployed code holds a v4 connection with no versionchange handler.
  expect(await runProbe(pageA, "openLegacyConnectionProbe", label)).toBe(true)

  const blocked = (await runProbe(
    pageB,
    "openHigherLifecycleProbe",
    label,
    5,
  )) as {
    ok: boolean
    session: string
    reason?: string
  }
  expect(blocked.ok).toBe(false)
  expect(blocked.session).toBe("ReloadRequired")
  expect(blocked.reason).toBe("Blocked")

  // Closing the old owner lets the abandoned request complete. The public
  // factory guard must close that late connection; otherwise the next upgrade
  // stays blocked forever.
  expect(await runProbe(pageA, "closeLegacyConnectionProbe", label)).toBe(true)
  let next: { ok: boolean; session: string; reason?: string } = {
    ok: false,
    session: "Uninitialized",
  }
  for (let attempt = 0; attempt < 5 && !next.ok; attempt++) {
    next = (await runProbe(pageB, "openHigherLifecycleProbe", label, 6)) as {
      ok: boolean
      session: string
      reason?: string
    }
    if (!next.ok) {
      await runProbe(pageB, "closeHigherLifecycleProbe", label, 6)
      await new Promise((resolve) => setTimeout(resolve, 100))
    }
  }
  expect(next.ok).toBe(true)

  await runProbe(pageB, "closeHigherLifecycleProbe", label, 6)
  await runProbe(pageB, "closeHigherLifecycleProbe", label, 5)
  await context.close()
})

test("account A disposal closes its owner while B works and A journal keys survive", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const result = (await runProbe(
    page,
    "runAccountSwitchProbe",
    crypto.randomUUID(),
  )) as {
    aRows: Array<string>
    bRows: Array<string>
    sessionAfterDispose: string
    deleteResult: string
    checkpointKept: boolean
    pendingKept: boolean
    databasesDiffer: boolean
  }
  expect(result.aRows).toEqual(["fox"])
  expect(result.bRows).toEqual(["bear"])
  expect(result.sessionAfterDispose).toBe("Released")
  // The disposed connection must not block deleting its own database.
  expect(result.deleteResult).toBe("deleted")
  expect(result.checkpointKept).toBe(true)
  expect(result.pendingKept).toBe(true)
  expect(result.databasesDiffer).toBe(true)
  await context.close()
})

test("an explicit data repair keeps the database and authoritative journal", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const result = (await runProbe(
    page,
    "runDataRepairProbe",
    crypto.randomUUID(),
  )) as {
    repaired: string
    rows: Array<string>
    journalEntries: number
    databasePresent: boolean
  }
  expect(result.repaired).toBe("repaired")
  expect(result.rows).toEqual(["fox"])
  expect(result.journalEntries).toBe(1)
  expect(result.databasePresent).toBe(true)
  await context.close()
})

test("owner disposal while the first open is pending releases waiters and closes a late connection", async ({
  browser,
}) => {
  const context = await browser.newContext()
  const page = await context.newPage()
  await page.goto("/")
  const result = (await runProbe(
    page,
    "runPendingReleaseProbe",
    crypto.randomUUID(),
  )) as {
    sessionAfterDispose: string
    acquire: string
    waiter: string
    lateConnectionClosed: boolean
    deleteResult: string
    sessionAfterLate: string
  }
  // Scheduling is injected through a public factory facade, not an OS crash.
  expect(result.sessionAfterDispose).toBe("Released")
  expect(result.acquire).toBe("ProjectionSessionError")
  expect(result.waiter).toBe("ProjectionSessionError")
  expect(result.lateConnectionClosed).toBe(true)
  expect(result.deleteResult).toBe("deleted")
  expect(result.sessionAfterLate).toBe("Released")
  await context.close()
})
