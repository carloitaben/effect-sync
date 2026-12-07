import { describe, expect, it, beforeAll } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import { EventJournal, type EventLogMessage } from "effect/eventlog"
import * as Exit from "effect/Exit"
import {
  BookmarkProjectionDomain,
  makeBookmarkProjection,
} from "../src/bookmarks/BookmarkMaterializer.ts"
import {
  BookmarkProjectionTable,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import { accountProjectionDatabase } from "../src/replication/AccountProjectionSchema.ts"
import { inspectPendingEntries } from "../src/replication/JournalReplay.ts"
import {
  ProjectionBindingError,
  ProjectionError,
  ProjectionRepairRequired,
  ProjectionResetPending,
  makeProjectionMaterializer,
} from "../src/replication/ProjectionMaterializer.ts"
import {
  bookmark,
  coldReplay,
  deleteMeta,
  importRemote,
  insertProgress,
  inspectMeta,
  inspectProgress,
  inspectRows,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  remoteEntry,
  seedSibling,
  setMeta,
  setRow,
  uniqueDatabase,
  writeLocal,
} from "./bookmark-materializer-harness.ts"

const account = "alice"
const storeId: EventLogMessage.StoreId = BookmarkStore.make(account)
const namespace = String(storeId)

beforeAll(installJournalGlobals)

const typedFailure = <A, E>(exit: Exit.Exit<A, E>): E => {
  if (Exit.isSuccess(exit)) throw new Error("expected a failure")
  const failure = Cause.findErrorOption(exit.cause)
  if (failure._tag === "None") throw new Error("expected a typed failure")
  return failure.value
}

const normalized = (rows: ReadonlyArray<BookmarkProjectionRow>) =>
  [...rows]
    .map((row) => ({
      characterId: row.characterId,
      createdAt: row.createdAt.getTime(),
    }))
    .sort((a, b) => a.characterId.localeCompare(b.characterId))

const normalizedOracle = (rows: ReadonlyMap<string, { createdAt: Date }>) =>
  [...rows]
    .map(([characterId, row]) => ({
      characterId,
      createdAt: row.createdAt.getTime(),
    }))
    .sort((a, b) => a.characterId.localeCompare(b.characterId))

const sortedIds = (entries: ReadonlyArray<{ readonly idString: string }>) =>
  entries.map((entry) => entry.idString).sort()

const sortedProgress = (rows: ReadonlyArray<{ readonly entryId: string }>) =>
  rows.map((row) => row.entryId).sort()

const setup = (label: string) =>
  Effect.gen(function* () {
    const projectionDatabase = uniqueDatabase(`${label}-projection`)
    const journalDatabase = uniqueDatabase(`${label}-journal`)
    const owner = yield* makeOwner(projectionDatabase)
    const journal = yield* makeJournal(journalDatabase)
    const materializer = yield* makeBookmarkProjection({
      account,
      owner,
      journal,
    })
    return {
      projectionDatabase,
      journalDatabase,
      owner,
      journal,
      materializer,
    }
  })

describe("bookmark projection materializer", () => {
  it.live(
    "matches native cold replay for late older set, patch, remove, empty and missing-row entries",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, materializer } =
            yield* setup("parity")

          yield* writeLocal(journal, [
            BookmarkRow.set(bookmark("fox", 100)),
            BookmarkRow.set(bookmark("wolf", 100)),
          ])
          const first = yield* materializer.apply
          expect(first).toMatchObject({
            revision: 1,
            appliedEntries: 2,
            rebuilt: false,
          })

          const expectParity = Effect.gen(function* () {
            const rows = yield* materializer.all
            const oracle = yield* coldReplay(journal, storeId)
            expect(normalized(rows)).toEqual(normalizedOracle(oracle))
            return rows
          })

          expect(
            (yield* expectParity).map((row) => row.characterId).sort(),
          ).toEqual(["fox", "wolf"])

          const remoteId = EventJournal.makeRemoteIdUnsafe()
          const lateEntries = [
            remoteEntry(50, 0, BookmarkRow.set(bookmark("fox", 50))),
            remoteEntry(
              25,
              1,
              BookmarkRow.patch("fox", { createdAt: new Date(75) }),
            ),
            remoteEntry(40, 2, BookmarkRow.remove("wolf")),
            remoteEntry(
              30,
              3,
              BookmarkRow.patch("bear", { createdAt: new Date(30) }),
            ),
            remoteEntry(20, 4, BookmarkRow.patch("fox", {})),
          ]

          for (const entry of lateEntries) {
            yield* importRemote(journal, remoteId, [entry])
            const result = yield* materializer.apply
            expect(result.appliedEntries).toBe(1)
            const rows = yield* expectParity
            expect(
              rows
                .find((row) => row.characterId === "fox")
                ?.createdAt.getTime(),
            ).toBe(100)
            expect(rows.some((row) => row.characterId === "bear")).toBe(false)
            expect(rows.some((row) => row.characterId === "wolf")).toBe(true)
          }

          const beforeDuplicate = yield* inspectMeta(
            projectionDatabase,
            namespace,
          )
          expect(beforeDuplicate?.revision).toBe(6)

          yield* importRemote(journal, remoteId, lateEntries)
          const duplicate = yield* materializer.apply
          expect(duplicate).toMatchObject({
            appliedEntries: 0,
            changedRows: 0,
          })
          expect(duplicate.revision).toBe(6)
          yield* expectParity
          expect((yield* materializer.get("fox"))?.createdAt.getTime()).toBe(
            100,
          )
        }),
      ),
  )

  it.live("no-op apply and reopen do not re-apply durable progress", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { journalDatabase, projectionDatabase, journal, materializer } =
          yield* setup("reopen")
        yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 100))])
        expect((yield* materializer.apply).revision).toBe(1)
        const again = yield* materializer.apply
        expect(again).toMatchObject({
          revision: 1,
          appliedEntries: 0,
        })

        const reopenedOwner = yield* makeOwner(projectionDatabase)
        const reopenedJournal = yield* makeJournal(journalDatabase)
        const reopened = yield* makeBookmarkProjection({
          account,
          owner: reopenedOwner,
          journal: reopenedJournal,
        })
        const reopenedResult = yield* reopened.apply
        expect(reopenedResult).toMatchObject({
          revision: 1,
          appliedEntries: 0,
        })
        expect((yield* reopened.all).map((row) => row.characterId)).toEqual([
          "fox",
        ])
        expect(
          (yield* inspectProgress(projectionDatabase, namespace)).length,
        ).toBe(1)
      }),
    ),
  )

  it.live(
    "rebuild re-derives only the resource, preserves the journal and pending uploads",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { projectionDatabase, journal, materializer } =
            yield* setup("rebuild")
          yield* writeLocal(journal, [
            BookmarkRow.set(bookmark("fox", 100)),
            BookmarkRow.set(bookmark("wolf", 100)),
          ])
          yield* materializer.apply
          const beforeMeta = yield* inspectMeta(projectionDatabase, namespace)
          expect(beforeMeta?.revision).toBe(1)

          const sibling = String(BookmarkStore.make("sibling"))
          yield* seedSibling(projectionDatabase, sibling)
          yield* setRow(projectionDatabase, {
            namespace,
            characterId: "ghost",
            createdAt: new Date(999),
          })
          yield* setRow(projectionDatabase, {
            namespace,
            characterId: "fox",
            createdAt: new Date(999),
          })

          const journalIdsBefore = sortedIds(yield* journal.entries)
          const remoteId = EventJournal.makeRemoteIdUnsafe()
          const pendingBefore = sortedIds(
            yield* inspectPendingEntries(journal, remoteId),
          )

          const rebuilt = yield* materializer.rebuild
          expect(rebuilt.rebuilt).toBe(true)
          expect(rebuilt.revision).toBe(2)

          const rows = yield* inspectRows(projectionDatabase, namespace)
          expect(normalized(rows)).toEqual([
            { characterId: "fox", createdAt: 100 },
            { characterId: "wolf", createdAt: 100 },
          ])
          const oracle = yield* coldReplay(journal, storeId)
          expect(normalized(rows)).toEqual(normalizedOracle(oracle))

          const progress = yield* inspectProgress(projectionDatabase, namespace)
          expect(sortedProgress(progress)).toEqual(journalIdsBefore)
          const afterMeta = yield* inspectMeta(projectionDatabase, namespace)
          expect(afterMeta).toMatchObject({
            schemaVersion: 1,
            revision: 2,
            resetEpoch: 0,
            resetPending: false,
          })

          expect(
            normalized(yield* inspectRows(projectionDatabase, sibling)),
          ).toEqual([{ characterId: "sibling", createdAt: 7 }])
          expect(
            (yield* inspectProgress(projectionDatabase, sibling)).map(
              (row) => row.entryId,
            ),
          ).toEqual(["sibling-entry"])
          expect(yield* inspectMeta(projectionDatabase, sibling)).toMatchObject(
            {
              revision: 7,
              resetEpoch: 0,
            },
          )

          expect(sortedIds(yield* journal.entries)).toEqual(journalIdsBefore)
          expect(
            sortedIds(yield* inspectPendingEntries(journal, remoteId)),
          ).toEqual(pendingBefore)
          expect(yield* journal.entries).not.toHaveLength(0)
        }),
      ),
  )

  it.live(
    "schema, lost progress, and missing meta require an explicit rebuild",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, materializer } =
            yield* setup("repair")
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 100))])
          yield* materializer.apply
          const meta = yield* inspectMeta(projectionDatabase, namespace)
          if (meta === undefined) throw new Error("expected meta")

          yield* setMeta(projectionDatabase, { ...meta, schemaVersion: 999 })
          const schemaFailure = typedFailure(
            yield* Effect.exit(materializer.apply),
          )
          expect(schemaFailure).toBeInstanceOf(ProjectionRepairRequired)
          expect(String((schemaFailure as Error).message)).toContain("rebuild")
          expect(
            typedFailure(yield* Effect.exit(materializer.all)),
          ).toBeInstanceOf(ProjectionRepairRequired)

          yield* materializer.rebuild
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toMatchObject({
            schemaVersion: 1,
          })

          yield* insertProgress(projectionDatabase, {
            namespace,
            entryId: "not-in-journal",
          })
          const progressFailure = typedFailure(
            yield* Effect.exit(materializer.apply),
          )
          expect(progressFailure).toBeInstanceOf(ProjectionRepairRequired)
          expect((progressFailure as ProjectionRepairRequired).reason).toBe(
            "progress-unknown",
          )
          // A known unhealthy state is never served as a healthy persisted read.
          expect(
            typedFailure(yield* Effect.exit(materializer.all)),
          ).toBeInstanceOf(ProjectionRepairRequired)

          yield* materializer.rebuild
          expect(
            (yield* inspectProgress(projectionDatabase, namespace)).map(
              (row) => row.entryId,
            ),
          ).toEqual(sortedIds(yield* journal.entries))

          yield* deleteMeta(projectionDatabase, namespace)
          const missingMeta = typedFailure(yield* Effect.exit(materializer.all))
          expect(missingMeta).toBeInstanceOf(ProjectionRepairRequired)
          expect((missingMeta as ProjectionRepairRequired).reason).toBe(
            "materialization",
          )
          // Rebuild is the explicit recovery, and this instance keeps the fence
          // monotonic even though the durable meta row was lost.
          const rebuiltAfterMetaLoss = yield* materializer.rebuild
          expect(rebuiltAfterMetaLoss.revision).toBe(4)
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toMatchObject({
            revision: 4,
            schemaVersion: 1,
          })
          expect(
            normalized(yield* inspectRows(projectionDatabase, namespace)),
          ).toEqual([{ characterId: "fox", createdAt: 100 }])
        }),
      ),
  )

  it.live(
    "a pending reset gates reads, applies, and rebuilds without touching the journal",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, materializer } =
            yield* setup("reset-pending")
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 100))])
          yield* materializer.apply
          const meta = yield* inspectMeta(projectionDatabase, namespace)
          if (meta === undefined) throw new Error("expected meta")
          yield* setMeta(projectionDatabase, { ...meta, resetPending: true })
          const journalIds = sortedIds(yield* journal.entries)

          expect(
            typedFailure(yield* Effect.exit(materializer.all)),
          ).toBeInstanceOf(ProjectionResetPending)
          expect(
            typedFailure(yield* Effect.exit(materializer.apply)),
          ).toBeInstanceOf(ProjectionResetPending)
          expect(
            typedFailure(yield* Effect.exit(materializer.rebuild)),
          ).toBeInstanceOf(ProjectionResetPending)
          expect(sortedIds(yield* journal.entries)).toEqual(journalIds)
          expect(
            normalized(yield* inspectRows(projectionDatabase, namespace)),
          ).toEqual([{ characterId: "fox", createdAt: 100 }])
        }),
      ),
  )

  it.live(
    "a journal read failure is visible and never treated as an empty journal",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, owner } =
            yield* setup("journal-failure")
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 100))])
          const healthy = yield* makeBookmarkProjection({
            account,
            owner,
            journal,
          })
          yield* healthy.apply

          const failingJournal = {
            ...journal,
            entries: Effect.fail(
              new EventJournal.EventJournalError({
                method: "entries",
                cause: new Error("journal unavailable"),
              }),
            ),
          }
          const materializer = yield* makeBookmarkProjection({
            account,
            owner,
            journal: failingJournal,
          })
          const failure = typedFailure(yield* Effect.exit(materializer.rebuild))
          expect(failure).toBeInstanceOf(ProjectionError)
          expect((failure as ProjectionError).operation).toBe("journal-read")

          expect(
            normalized(yield* inspectRows(projectionDatabase, namespace)),
          ).toEqual([{ characterId: "fox", createdAt: 100 }])
          expect(
            (yield* inspectProgress(projectionDatabase, namespace)).length,
          ).toBe(1)
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toMatchObject({
            revision: 1,
          })
        }),
      ),
  )

  it.live(
    "a write failure rolls back rows, progress, and meta atomically",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, owner } =
            yield* setup("rollback")
          const failingDomain = {
            ...BookmarkProjectionDomain,
            writeRows: (
              qb: Parameters<typeof BookmarkProjectionDomain.writeRows>[0],
              space: string,
              changes: Parameters<typeof BookmarkProjectionDomain.writeRows>[2],
            ) =>
              Effect.gen(function* () {
                const first = changes[0]
                if (first !== undefined)
                  yield* BookmarkProjectionDomain.writeRows(qb, space, [first])
                return yield* Effect.fail(
                  new ProjectionError({
                    operation: "apply",
                    cause: new Error("forced write failure"),
                  }),
                )
              }),
          }
          const materializer = yield* makeProjectionMaterializer({
            account,
            owner,
            journal,
            storeId,
            resource: BookmarkStore,
            domain: failingDomain,
          })
          yield* writeLocal(journal, [
            BookmarkRow.set(bookmark("fox", 100)),
            BookmarkRow.set(bookmark("wolf", 100)),
          ])

          expect(
            typedFailure(yield* Effect.exit(materializer.apply)),
          ).toBeInstanceOf(ProjectionError)
          expect(yield* inspectRows(projectionDatabase, namespace)).toEqual([])
          expect(yield* inspectProgress(projectionDatabase, namespace)).toEqual(
            [],
          )
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toBeUndefined()
        }),
      ),
  )

  it.live("rejects a mismatched account/resource namespace", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { journal, owner } = yield* setup("binding")
        const failure = typedFailure(
          yield* Effect.exit(
            makeProjectionMaterializer({
              account,
              owner,
              journal,
              storeId: BookmarkStore.make("bob"),
              resource: BookmarkStore,
              domain: BookmarkProjectionDomain,
            }),
          ),
        )
        expect(failure).toBeInstanceOf(ProjectionBindingError)
      }),
    ),
  )

  it.live("keeps account projection databases separate", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const serverUrl = uniqueDatabase("server")
        const aliceDatabase = accountProjectionDatabase({
          serverUrl,
          userId: account,
        })
        const bobDatabase = accountProjectionDatabase({
          serverUrl,
          userId: "bob",
        })
        expect(aliceDatabase).not.toBe(bobDatabase)
        const aliceOwner = yield* makeOwner(aliceDatabase)
        yield* aliceOwner.use((handle) =>
          handle.qb.from(BookmarkProjectionTable.tableName).upsert({
            namespace,
            characterId: "fox",
            createdAt: new Date(100),
          }),
        )
        expect(
          normalized(yield* inspectRows(aliceDatabase, namespace)),
        ).toEqual([{ characterId: "fox", createdAt: 100 }])
        expect(yield* inspectRows(bobDatabase, namespace)).toEqual([])
      }),
    ),
  )
})
