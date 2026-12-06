import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbQueryBuilder,
  IndexedDbVersion,
} from "@effect/platform-browser"
import * as BrowserKeyValueStore from "@effect/platform-browser/BrowserKeyValueStore"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import {
  BookmarkProjectionDomain,
  BookmarkProjectionSchema,
  BookmarkProjectionTable,
  BookmarkProjectionVersion,
  BookmarkProjectionVersionV2,
  LegacyProgressTable,
  MaterializedBookmarks,
} from "../src/bookmarks/BookmarkProjection.ts"
import * as BookmarkProjectionReplica from "../src/bookmarks/BookmarkProjectionReplica.ts"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import {
  ProgressTable,
  ProjectionError,
  ProjectionMetaTable,
  ProjectionResetTable,
  bindingToken,
  digestRows,
  makeProjection,
} from "../src/replication/Projection.ts"
import type { ProjectionService } from "../src/replication/Projection.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"
import {
  discardGate,
  discardIfScheduled,
  localProjection,
  make as makePlatform,
} from "../src/sync/BrowserPlatform.ts"

// P02 browser probe: real IndexedDB, the real decorated journal hint, and the
// native Schema.Date roundtrip. This is evidence for commit ordering,
// same-tab discovery, patch/remove inside the native transaction, and a
// mid-transaction rollback. Not cross-tab or performance evidence.

type BookmarkWrite = {
  readonly event: string
  readonly payload: Schema.Schema.Type<typeof BookmarkRow.payload>
}

const encodeWrite = (write: BookmarkWrite) =>
  Schema.encodeSync(SchemaBinary.toCodec(BookmarkRow.payload))(write.payload)

const payloadOf = (bookmark: Bookmark) => encodeWrite(BookmarkRow.set(bookmark))

const waitFor = (
  projection: ProjectionService<Bookmark>,
  predicate: (rows: ReadonlyArray<Bookmark>) => boolean,
  timeout = 4_000,
) =>
  Effect.retry(
    Effect.gen(function* () {
      const status = yield* projection.status
      if (status._tag === "failed")
        return yield* Effect.fail(
          new Error(`projection failed: ${status.error.operation}`),
        )
      const rows = yield* projection.read
      return predicate(rows) ? rows : yield* Effect.fail("not ready")
    }),
    { schedule: Schedule.spaced("10 millis"), times: Math.ceil(timeout / 10) },
  )

const writeOne = (
  journal: EventJournal.EventJournal["Service"],
  primaryKey: string,
  write: BookmarkWrite,
) =>
  journal.writeMany({
    entries: [
      {
        event: write.event,
        primaryKey,
        payload: encodeWrite(write),
      },
    ],
    effect: () => Effect.void,
  })

export const runBookmarkProjectionProbe = async (label: string) => {
  const journalDatabase = `p02-probe-journal-${label}`
  const database = `p02-probe-projection-${label}`
  const storeId = "bookmarks:probe"
  const platform = makePlatform(window.location.origin)

  const program = Effect.gen(function* () {
    const first = yield* Scope.make()
    const journalContext = yield* Layer.buildWithScope(
      platform.journal(journalDatabase),
      first,
    )
    const writeJournal = Context.get(journalContext, EventJournal.EventJournal)
    const options = {
      database,
      journalDatabase,
      storeId: EventLogMessage.StoreId.make(storeId),
      indexedDb: IndexedDb.layerWindow,
      journal: localProjection.journal,
    }
    const projection = yield* makeProjection(BookmarkProjectionDomain, options)
    yield* projection.started

    // Local write: the decorated journal posts the same-tab hint after commit.
    const writeStarted = performance.now()
    yield* writeOne(
      writeJournal,
      "fox",
      BookmarkRow.set({
        characterId: "fox",
        createdAt: new Date(1),
      }),
    )
    const journalMs = performance.now() - writeStarted
    const waitStarted = performance.now()
    yield* waitFor(projection, (rows) => rows.length === 1)
    const materializedMs = performance.now() - waitStarted
    const readStarted = performance.now()
    const localRows = yield* projection.read
    const readMs = performance.now() - readStarted
    const localStatus = yield* projection.status
    const localCounters = {
      journalEntries:
        localStatus._tag === "ready" ? localStatus.journalEntries : -1,
      appliedEntries:
        localStatus._tag === "ready" ? localStatus.appliedEntries : -1,
    }

    // Remote import through the same decorated journal: also same-tab hint.
    const remoteId = EventJournal.makeRemoteIdUnsafe()
    const remoteStarted = performance.now()
    yield* writeJournal.writeFromRemote({
      remoteId,
      entries: [
        new EventJournal.RemoteEntry({
          remoteSequence: 1,
          entry: new EventJournal.Entry({
            id: EventJournal.makeEntryIdUnsafe(),
            event: BookmarkRow.tag,
            primaryKey: "wolf",
            payload: payloadOf({ characterId: "wolf", createdAt: new Date(2) }),
          }),
        }),
      ],
      effect: () => Effect.void,
    })
    const remoteJournalMs = performance.now() - remoteStarted
    const remoteWaitStarted = performance.now()
    yield* waitFor(projection, (rows) => rows.length === 2)
    const remoteMaterializedMs = performance.now() - remoteWaitStarted
    const remoteStatus = yield* projection.status

    // Patch an existing row and remove another inside the native transaction.
    const patchStarted = performance.now()
    yield* writeOne(
      writeJournal,
      "fox",
      BookmarkRow.patch("fox", { createdAt: new Date(10) }),
    )
    const patchJournalMs = performance.now() - patchStarted
    const patchWaitStarted = performance.now()
    yield* waitFor(projection, (rows) =>
      rows.some(
        (row) => row.characterId === "fox" && row.createdAt.getTime() === 10,
      ),
    )
    const patchMaterializedMs = performance.now() - patchWaitStarted
    const patchedRows = yield* projection.read

    const removeStarted = performance.now()
    yield* writeOne(writeJournal, "wolf", BookmarkRow.remove("wolf"))
    const removeJournalMs = performance.now() - removeStarted
    const removeWaitStarted = performance.now()
    yield* waitFor(
      projection,
      (rows) => rows.length === 1 && rows[0]?.characterId === "fox",
    )
    const removeMaterializedMs = performance.now() - removeWaitStarted
    const afterRemoveRows = yield* projection.read

    // Awaited post-commit materialization, the path the experimental mutation
    // uses after the journal write resolves. The plain journal posts no hint.
    const plainJournalContext = yield* Layer.buildWithScope(
      localProjection.journal(journalDatabase),
      first,
    )
    const plainJournal = Context.get(
      plainJournalContext,
      EventJournal.EventJournal,
    )
    yield* writeOne(
      plainJournal,
      "bear",
      BookmarkRow.set({
        characterId: "bear",
        createdAt: new Date(3),
      }),
    )
    const directStarted = performance.now()
    yield* projection.reconcile
    const directMaterializedMs = performance.now() - directStarted
    const directRows = yield* projection.read

    yield* Scope.close(first, Exit.void)

    // Reopen: startup reads the durable journal but applies zero handlers.
    const second = yield* Scope.make()
    const reopened = yield* makeProjection(BookmarkProjectionDomain, options)
    const startupStarted = performance.now()
    const reopenedRows = yield* reopened.read
    const startupMs = performance.now() - startupStarted
    const reopenedStatus = yield* reopened.status
    yield* Scope.close(second, Exit.void)

    const dates = reopenedRows.map((row) => row.createdAt instanceof Date)
    return {
      localRows: localRows.map((row) => ({
        id: row.characterId,
        createdAt: row.createdAt.getTime(),
      })),
      localCounters,
      remoteApplied:
        remoteStatus._tag === "ready" ? remoteStatus.appliedEntries : -1,
      patched: patchedRows
        .filter((row) => row.characterId === "fox")
        .map((row) => row.createdAt.getTime()),
      afterRemoveRows: afterRemoveRows.map((row) => row.characterId).sort(),
      directRows: directRows.length,
      reopened: {
        rowCount: reopenedRows.length,
        dates,
        journalEntries:
          reopenedStatus._tag === "ready" ? reopenedStatus.journalEntries : -1,
        appliedEntries:
          reopenedStatus._tag === "ready" ? reopenedStatus.appliedEntries : -1,
      },
      timings: {
        journalMs,
        materializedMs,
        readMs,
        remoteJournalMs,
        remoteMaterializedMs,
        patchJournalMs,
        patchMaterializedMs,
        removeJournalMs,
        removeMaterializedMs,
        directMaterializedMs,
        startupMs,
      },
    }
  })

  return Effect.runPromise(Effect.scoped(program))
}

/**
 * A mid-transaction write failure after the first row upsert. Uses a plain
 * journal for writes so no automatic hint can retry before inspection.
 */
export const runBookmarkTransactionFailureProbe = async (label: string) => {
  const journalDatabase = `p02-txn-journal-${label}`
  const database = `p02-txn-projection-${label}`
  const storeId = "bookmarks:txn"
  let failOnce = true
  const domain: typeof BookmarkProjectionDomain = {
    ...BookmarkProjectionDomain,
    write: (input) => {
      const fails =
        failOnce &&
        input.prepared.some(
          (op) => op._tag === "set" && op.row.characterId === "boom",
        )
      if (!fails) return BookmarkProjectionDomain.write(input)
      failOnce = false
      return BookmarkProjectionDomain.write(input).pipe(
        Effect.andThen(
          Effect.fail(
            new ProjectionError({
              operation: "apply",
              cause: new Error("failure after row upsert"),
            }),
          ),
        ),
      )
    },
  }
  const inspect = Effect.gen(function* () {
    const qb = yield* BookmarkProjectionSchema.getQueryBuilder
    return {
      rows: yield* qb.from(BookmarkProjectionTable.tableName).select(),
      progress: yield* qb
        .from(ProgressTable.tableName)
        .select("byNamespace")
        .equals(storeId),
    }
  }).pipe(
    Effect.provide(
      BookmarkProjectionSchema.layer(database).pipe(
        Layer.provide(IndexedDb.layerWindow),
      ),
    ),
  )

  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const journalContext = yield* Layer.buildWithScope(
      localProjection.journal(journalDatabase),
      scope,
    )
    const writeJournal = Context.get(journalContext, EventJournal.EventJournal)
    const projection = yield* makeProjection(domain, {
      database,
      journalDatabase,
      storeId: EventLogMessage.StoreId.make(storeId),
      indexedDb: IndexedDb.layerWindow,
      journal: localProjection.journal,
    })
    yield* projection.started
    yield* writeJournal.writeMany({
      entries: [
        {
          event: BookmarkRow.tag,
          primaryKey: "ok",
          payload: payloadOf({ characterId: "ok", createdAt: new Date(1) }),
        },
        {
          event: BookmarkRow.tag,
          primaryKey: "boom",
          payload: payloadOf({ characterId: "boom", createdAt: new Date(2) }),
        },
      ],
      effect: () => Effect.void,
    })
    yield* projection.reconcile
    const failedStatus = yield* projection.status
    const failed = yield* inspect
    yield* projection.reconcile
    const recoveredStatus = yield* projection.status
    const recovered = yield* inspect
    yield* Scope.close(scope, Exit.void)
    return {
      failedStatus: failedStatus._tag,
      failedRows: failed.rows.map((row) => row.characterId),
      failedProgress: failed.progress.length,
      recoveredStatus: recoveredStatus._tag,
      recoveredRows: recovered.rows.map((row) => row.characterId).sort(),
      recoveredProgress: recovered.progress.length,
    }
  })

  return Effect.runPromise(Effect.scoped(program))
}

// ---------------------------------------------------------------------------
// P03a: journal-only crash recovery, derived rebuild, and native migration.
// ---------------------------------------------------------------------------

const projectionOptions = (
  database: string,
  journalDatabase: string,
  storeId: EventLogMessage.StoreId,
) => ({
  database,
  journalDatabase,
  storeId,
  indexedDb: IndexedDb.layerWindow,
  journal: localProjection.journal,
})

const withProjectionSchema = <A, E>(
  database: string,
  f: (
    qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<
      typeof BookmarkProjectionVersion
    >,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const qb = yield* BookmarkProjectionSchema.getQueryBuilder
    return yield* f(qb)
  }).pipe(
    Effect.provide(
      BookmarkProjectionSchema.layer(database).pipe(
        Layer.provide(IndexedDb.layerWindow),
      ),
    ),
    Effect.orDie,
  )

const inspectProjection = (
  database: string,
  storeId: EventLogMessage.StoreId,
) =>
  withProjectionSchema(database, (qb) =>
    Effect.gen(function* () {
      return {
        rows: yield* qb.from(BookmarkProjectionTable.tableName).select(),
        ledger: yield* qb
          .from(ProgressTable.tableName)
          .select("byNamespace")
          .equals(storeId),
        meta: yield* qb
          .from(ProjectionMetaTable.tableName)
          .select()
          .equals(storeId),
        reset: yield* qb
          .from(ProjectionResetTable.tableName)
          .select()
          .equals(storeId),
      }
    }),
  )

const rawEdit = (
  database: string,
  table: string,
  edit: (store: IDBObjectStore) => void,
) =>
  withProjectionSchema(database, (qb) =>
    Effect.callback<void, Error>((resume) => {
      const tx = qb.database.current.transaction([table], "readwrite")
      edit(tx.objectStore(table))
      tx.oncomplete = () => resume(Effect.void)
      tx.onerror = () =>
        resume(Effect.fail(tx.error ?? new Error("raw edit failed")))
    }),
  )

const inspectRowsMeta = (database: string, storeId: EventLogMessage.StoreId) =>
  withProjectionSchema(database, (qb) =>
    Effect.gen(function* () {
      return {
        rows: yield* qb.from(BookmarkProjectionTable.tableName).select(),
        meta: yield* qb
          .from(ProjectionMetaTable.tableName)
          .select()
          .equals(storeId),
        reset: yield* qb
          .from(ProjectionResetTable.tableName)
          .select()
          .equals(storeId),
      }
    }),
  )

const rawCount = (database: string, table: string) =>
  withProjectionSchema(database, (qb) =>
    Effect.callback<number, Error>((resume) => {
      const request = qb.database.current
        .transaction([table], "readonly")
        .objectStore(table)
        .count()
      request.onsuccess = () => resume(Effect.succeed(request.result))
      request.onerror = () =>
        resume(Effect.fail(request.error ?? new Error("raw count failed")))
    }),
  )

const writeCrashEntries = (
  journal: EventJournal.EventJournal["Service"],
  entries: ReadonlyArray<{
    readonly characterId: string
    readonly msecs: number
  }>,
) =>
  journal.writeMany({
    // `writeMany` requires a non-empty entry tuple; seed the first, map the rest.
    entries: [
      {
        event: BookmarkRow.tag,
        primaryKey: entries[0]!.characterId,
        payload: payloadOf({
          characterId: entries[0]!.characterId,
          createdAt: new Date(entries[0]!.msecs),
        }),
      },
      ...entries.slice(1).map((entry) => ({
        event: BookmarkRow.tag,
        primaryKey: entry.characterId,
        payload: payloadOf({
          characterId: entry.characterId,
          createdAt: new Date(entry.msecs),
        }),
      })),
    ],
    effect: () => Effect.void,
  })

/** Commit journal entries with no projection open, then stop. */
export const runCrashStageProbe = async (label: string) => {
  const journalDatabase = `p03a-crash-journal-${label}`
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      localProjection.journal(journalDatabase),
      scope,
    )
    const journal = Context.get(context, EventJournal.EventJournal)
    yield* writeCrashEntries(journal, [
      { characterId: "fox", msecs: 1 },
      { characterId: "bear", msecs: 2 },
    ])
    yield* Scope.close(scope, Exit.void)
    return { journalEntries: 2 }
  })
  return Effect.runPromise(program)
}

/** Reopen after a crash between journal commit and projection state. */
export const runCrashRecoveryProbe = async (label: string) => {
  const journalDatabase = `p03a-crash-journal-${label}`
  const database = `p03a-crash-projection-${label}`
  const storeId = EventLogMessage.StoreId.make("bookmarks:crash")
  const program = Effect.gen(function* () {
    const projection = yield* makeProjection(
      BookmarkProjectionDomain,
      projectionOptions(database, journalDatabase, storeId),
    )
    const rows = yield* projection.read
    const status = yield* projection.status
    const inspected = yield* inspectProjection(database, storeId)
    return {
      rows: rows
        .map((row) => ({
          id: row.characterId,
          createdAt: row.createdAt.getTime(),
        }))
        .sort((a, b) => a.id.localeCompare(b.id)),
      status: status._tag,
      appliedEntries: status._tag === "ready" ? status.appliedEntries : -1,
      journalScans: status._tag === "ready" ? status.journalScans : -1,
      ledger: inspected.ledger.length,
      meta: inspected.meta.map((row) => ({
        binding: row.binding,
        generation: row.generation,
        rowCount: row.rowCount,
      })),
    }
  })
  return Effect.runPromise(Effect.scoped(program))
}

/**
 * Materialize, damage derived state through a second real connection, then
 * reopen and assert an explicit rebuild from the retained journal.
 */
export const runDerivedRebuildProbe = async (
  label: string,
  mode: "rows" | "ledger" | "corrupt-ledger",
) => {
  const journalDatabase = `p03a-rebuild-journal-${label}`
  const database = `p03a-rebuild-projection-${label}`
  const storeId = EventLogMessage.StoreId.make("bookmarks:rebuild")
  const options = projectionOptions(database, journalDatabase, storeId)
  const program = Effect.gen(function* () {
    const firstScope = yield* Scope.make()
    const first = yield* makeProjection(BookmarkProjectionDomain, options).pipe(
      Effect.provideService(Scope.Scope, firstScope),
    )
    yield* first.started
    const journalScope = yield* Scope.make()
    const journalContext = yield* Layer.buildWithScope(
      localProjection.journal(journalDatabase),
      journalScope,
    )
    const journal = Context.get(journalContext, EventJournal.EventJournal)
    yield* writeCrashEntries(journal, [
      { characterId: "fox", msecs: 1 },
      { characterId: "bear", msecs: 2 },
    ])
    yield* first.reconcile
    const before = yield* inspectProjection(database, storeId)
    const generation = before.meta[0]?.generation
    yield* Scope.close(journalScope, Exit.void)
    yield* Scope.close(firstScope, Exit.void)

    if (mode === "rows") {
      yield* rawEdit(database, BookmarkProjectionTable.tableName, (store) =>
        store.delete("fox"),
      )
    } else if (mode === "ledger") {
      yield* rawEdit(database, ProgressTable.tableName, (store) =>
        store.clear(),
      )
    } else {
      yield* rawEdit(database, ProgressTable.tableName, (store) =>
        store.put({ namespace: storeId, entryId: "corrupt", appliedAt: 1 }),
      )
    }

    const secondScope = yield* Scope.make()
    const second = yield* makeProjection(
      BookmarkProjectionDomain,
      options,
    ).pipe(Effect.provideService(Scope.Scope, secondScope))
    yield* second.started
    const status = yield* second.status
    let rows: ReadonlyArray<{
      readonly characterId: string
      readonly createdAt: Date
    }>
    let ledgerRawCount: number
    let metaRowCount: number
    let generationChanged: boolean
    if (status._tag === "blocked") {
      // A corrupt ledger cannot be read through the typed query builder. Read
      // the independently valid rows/meta and count the raw ledger rows.
      const readable = yield* inspectRowsMeta(database, storeId)
      rows = readable.rows
      metaRowCount = readable.meta[0]?.rowCount ?? -1
      generationChanged = readable.meta[0]?.generation !== generation
      ledgerRawCount = yield* rawCount(database, ProgressTable.tableName)
    } else {
      rows = yield* second.read
      const after = yield* inspectProjection(database, storeId)
      metaRowCount = after.meta[0]?.rowCount ?? -1
      generationChanged = after.meta[0]?.generation !== generation
      ledgerRawCount = after.ledger.length
    }
    yield* Scope.close(secondScope, Exit.void)
    return {
      mode,
      rows: rows
        .map((row) => ({
          id: row.characterId,
          createdAt: row.createdAt.getTime(),
        }))
        .sort((a, b) => a.id.localeCompare(b.id)),
      status: status._tag,
      reason: status._tag === "blocked" ? status.reason._tag : undefined,
      ledger: ledgerRawCount,
      generationChanged,
      metaRowCount,
    }
  })
  return Effect.runPromise(program)
}

const legacyProjectionSchema = IndexedDbDatabase.make(
  IndexedDbVersion.make(BookmarkProjectionTable, LegacyProgressTable),
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(BookmarkProjectionTable.tableName)
      yield* api.createObjectStore(LegacyProgressTable.tableName)
      yield* api.createIndex(LegacyProgressTable.tableName, "byNamespace")
    }),
)

/** Stage a real version-1 (P02) cache and journal, then stop. */
export const runMigrationStageProbe = async (label: string) => {
  const journalDatabase = `p03a-migration-journal-${label}`
  const database = `p03a-migration-projection-${label}`
  const storeId = EventLogMessage.StoreId.make("bookmarks:migration")
  const program = Effect.gen(function* () {
    const journalScope = yield* Scope.make()
    const journalContext = yield* Layer.buildWithScope(
      localProjection.journal(journalDatabase),
      journalScope,
    )
    const journal = Context.get(journalContext, EventJournal.EventJournal)
    yield* writeCrashEntries(journal, [{ characterId: "fox", msecs: 1 }])
    yield* Scope.close(journalScope, Exit.void)

    yield* Effect.gen(function* () {
      const qb = yield* legacyProjectionSchema.getQueryBuilder
      yield* qb
        .from(BookmarkProjectionTable.tableName)
        .upsert({ characterId: "fox", createdAt: new Date(1) })
      yield* qb.from(LegacyProgressTable.tableName).upsert({
        namespace: storeId,
        entryId: "legacy-entry",
        appliedAt: 1,
      })
    }).pipe(
      Effect.provide(
        legacyProjectionSchema
          .layer(database)
          .pipe(Layer.provide(IndexedDb.layerWindow)),
      ),
      Effect.orDie,
    )
    return { journalEntries: 1, legacyRows: 1 }
  })
  return Effect.runPromise(program)
}

/** Upgrade a real version-1 (P02) database and rebuild from the journal. */
export const runMigrationProbe = async (label: string) => {
  const journalDatabase = `p03a-migration-journal-${label}`
  const database = `p03a-migration-projection-${label}`
  const storeId = EventLogMessage.StoreId.make("bookmarks:migration")
  const program = Effect.gen(function* () {
    const projectionScope = yield* Scope.make()
    const projection = yield* makeProjection(
      BookmarkProjectionDomain,
      projectionOptions(database, journalDatabase, storeId),
    ).pipe(Effect.provideService(Scope.Scope, projectionScope))
    const rows = yield* projection.read
    const status = yield* projection.status
    const inspected = yield* inspectProjection(database, storeId)
    yield* Scope.close(projectionScope, Exit.void)
    return {
      rows: rows.map((row) => ({
        id: row.characterId,
        createdAt: row.createdAt.getTime(),
      })),
      status: status._tag,
      ledger: inspected.ledger.map((row) => ({
        entryId: row.entryId,
        event: row.event,
        primaryKey: row.primaryKey,
      })),
      meta: inspected.meta.length,
    }
  })
  return Effect.runPromise(program)
}

// ---------------------------------------------------------------------------
// P03b: fence-first reset, cross-tab coordination, and the write gate.
// ---------------------------------------------------------------------------

type ProbeRow = { readonly id: string; readonly createdAt: number }

const rowsOf = (rows: Iterable<Bookmark>): ReadonlyArray<ProbeRow> =>
  Array.from(rows)
    .map((row) => ({ id: row.characterId, createdAt: row.createdAt.getTime() }))
    .sort((a, b) => a.id.localeCompare(b.id))

const probeStore = (label: string) =>
  EventLogMessage.StoreId.make(`bookmarks:${label}`)

interface ProbeSession {
  readonly scope: Scope.Closeable
  readonly projection: ProjectionService<Bookmark>
  readonly journal: EventJournal.EventJournal["Service"]
  readonly database: string
  readonly journalDatabase: string
  readonly storage: KeyValueStore.KeyValueStore
}

const sessions = new Map<string, ProbeSession>()

const requireEntry = <A>(
  entries: ReadonlyMap<string, A>,
  label: string,
  kind: string,
): A => {
  const entry = entries.get(label)
  if (entry === undefined) throw new Error(`no ${kind} ${label}`)
  return entry
}

const requireSession = (label: string) =>
  requireEntry(sessions, label, "session")

const probeOptions = (
  database: string,
  journalDatabase: string,
  storeId: EventLogMessage.StoreId,
  storage: KeyValueStore.KeyValueStore,
) => ({
  ...projectionOptions(database, journalDatabase, storeId),
  resetGate: discardGate(replicaAddressForDatabase(journalDatabase), storage),
})

const sessionOptions = (label: string) => ({
  database: `p03b-projection-${label}`,
  journalDatabase: `p03b-journal-${label}`,
  storeId: probeStore(label),
})

const openSession = async (
  key: string,
  options: {
    readonly database: string
    readonly journalDatabase: string
    readonly storeId: EventLogMessage.StoreId
  },
) => {
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const storageContext = yield* Layer.buildWithScope(
      BrowserKeyValueStore.layerLocalStorage,
      scope,
    )
    const storage = Context.get(storageContext, KeyValueStore.KeyValueStore)
    const journalContext = yield* Layer.buildWithScope(
      localProjection.journal(options.journalDatabase),
      scope,
    )
    const journal = Context.get(journalContext, EventJournal.EventJournal)
    const projection = yield* makeProjection(
      BookmarkProjectionDomain,
      probeOptions(
        options.database,
        options.journalDatabase,
        options.storeId,
        storage,
      ),
    ).pipe(Effect.provideService(Scope.Scope, scope))
    yield* projection.started
    sessions.set(key, {
      scope,
      projection,
      journal,
      database: options.database,
      journalDatabase: options.journalDatabase,
      storage,
    })
    return {
      status: (yield* projection.status)._tag,
      database: options.database,
    }
  })
  return Effect.runPromise(program)
}

export const openProbeSession = async (label: string) =>
  openSession(label, sessionOptions(label))

/** Commit to the durable journal without opening a projection. */
export const writeJournalOnlyProbe = async (
  journalDatabase: string,
  id: string,
  msecs: number,
) => {
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      localProjection.journal(journalDatabase),
      scope,
    )
    const journal = Context.get(context, EventJournal.EventJournal)
    yield* writeCrashEntries(journal, [{ characterId: id, msecs }])
    const count = (yield* journal.entries).length
    yield* Scope.close(scope, Exit.void)
    return count
  })
  return Effect.runPromise(program)
}

/**
 * Open a probe session with explicit physical database names and store id.
 * Used to prove resource-scoped journal locks share one journal database.
 */
export const openProbeSessionScoped = async (
  key: string,
  journalDatabase: string,
  database: string,
  storeIdLabel: string,
) => {
  const opened = await openSession(key, {
    database,
    journalDatabase,
    storeId: EventLogMessage.StoreId.make(storeIdLabel),
  })
  return { status: opened.status }
}

export const writeProbeEntry = async (
  label: string,
  id: string,
  msecs: number,
) => {
  const session = requireSession(label)
  const program = Effect.gen(function* () {
    yield* writeCrashEntries(session.journal, [{ characterId: id, msecs }])
    yield* session.projection.reconcile
    return (yield* session.journal.entries).length
  })
  return Effect.runPromise(program)
}

export const writeProbeEntriesConcurrently = async (
  label: string,
  ids: ReadonlyArray<string>,
) => {
  const session = requireSession(label)
  return Effect.runPromise(
    Effect.forEach(
      ids,
      (id, index) =>
        writeCrashEntries(session.journal, [
          { characterId: id, msecs: index + 1 },
        ]),
      { concurrency: 1, discard: true },
    ),
  )
}

export const reconcileProbeSession = async (label: string) => {
  const session = requireSession(label)
  const program = Effect.gen(function* () {
    yield* session.projection.reconcile
    const status = yield* session.projection.status
    return { status: status._tag }
  })
  return Effect.runPromise(program)
}

export const readProbeSession = async (label: string) => {
  const session = requireSession(label)
  const program = Effect.gen(function* () {
    const status = yield* session.projection.status
    const read = yield* Effect.exit(session.projection.read)
    const inspected = yield* inspectProjection(
      session.database,
      probeStore(label),
    )
    return {
      status: status._tag,
      reason: status._tag === "blocked" ? status.reason._tag : undefined,
      phase:
        status._tag === "blocked" && status.reason._tag === "resetPending"
          ? status.reason.phase
          : undefined,
      rows: rowsOf(Exit.isSuccess(read) ? read.value : []),
      readBlocked: Exit.isFailure(read),
      journalEntries: (yield* session.journal.entries).length,
      ledger: inspected.ledger.length,
      reset: inspected.reset.map((row) => ({
        phase: row.phase,
        token: row.token,
        binding: row.binding,
      })),
      meta: inspected.meta.map((row) => ({
        generation: row.generation,
        rowCount: row.rowCount,
      })),
    }
  })
  return Effect.runPromise(program)
}

export const resetProbeSession = async (label: string) => {
  const session = requireSession(label)
  const program = Effect.gen(function* () {
    const result = yield* Effect.exit(session.projection.reset)
    const marker = yield* session.storage.get(
      replicaAddressForDatabase(session.journalDatabase).discardKey,
    )
    return {
      outcome: Exit.isSuccess(result) ? result.value : null,
      errorTag: Exit.isSuccess(result) ? undefined : errorTagOf(result.cause),
      marker: marker !== undefined,
    }
  })
  return Effect.runPromise(program)
}

export const closeProbeSession = async (label: string) => {
  const session = sessions.get(label)
  if (session === undefined) return false
  sessions.delete(label)
  await Effect.runPromise(Scope.close(session.scope, Exit.void))
  return true
}

const localStorageService = () =>
  Effect.runPromise(
    Effect.scoped(
      Effect.map(
        Layer.build(BrowserKeyValueStore.layerLocalStorage),
        (context) => Context.get(context, KeyValueStore.KeyValueStore),
      ),
    ),
  )

const probeJournalDatabase = (label: string) =>
  sessions.get(label)?.journalDatabase ??
  replicaProbes.get(label)?.journalDatabase ??
  `p03b-journal-${label}`

const probeStorage = (label: string) =>
  sessions.get(label)?.storage ?? localStorageService()

const keyState = (
  storage: KeyValueStore.KeyValueStore,
  journalDatabase: string,
) =>
  Effect.gen(function* () {
    const address = replicaAddressForDatabase(journalDatabase)
    return {
      marker: (yield* storage.get(address.discardKey)) !== undefined,
      checkpoint: (yield* storage.get(address.remoteIdKey)) !== undefined,
    }
  })

const errorTagOf = <E extends { readonly _tag: string }>(
  cause: Cause.Cause<E>,
): string => {
  const error = Cause.findErrorOption(cause)
  return error._tag === "Some" ? error.value._tag : "defect"
}

/** Run the existing consumer on this page (journal delete + checkpoint, marker last). */
export const consumeDiscardProbe = async (label: string) => {
  const storage = await probeStorage(label)
  const journalDatabase = probeJournalDatabase(label)
  return Effect.runPromise(
    Effect.gen(function* () {
      const result = yield* Effect.exit(
        discardIfScheduled(journalDatabase, storage),
      )
      const keys = yield* keyState(storage, journalDatabase)
      return {
        ok: Exit.isSuccess(result),
        error: Exit.isSuccess(result)
          ? undefined
          : String(Cause.squash(result.cause)),
        ...keys,
      }
    }),
  )
}

export const markerProbe = async (label: string) => {
  const storage = await probeStorage(label)
  const journalDatabase = probeJournalDatabase(label)
  return Effect.runPromise(keyState(storage, journalDatabase))
}

export const clearMarkerProbe = async (label: string) => {
  const storage = await probeStorage(label)
  const journalDatabase = probeJournalDatabase(label)
  return Effect.runPromise(
    Effect.gen(function* () {
      yield* storage.remove(
        replicaAddressForDatabase(journalDatabase).discardKey,
      )
      return true
    }),
  )
}

// --- Experimental replica probes: real pre-commit write gate ---------------

type ReplicaSpace = Effect.Success<
  ReturnType<BrowserReplica.Service["Service"]["space"]>
>

interface ReplicaProbe {
  readonly scope: Scope.Closeable
  readonly userId: string
  readonly space: ReplicaSpace
  readonly projection: ProjectionService<Bookmark>
  readonly journalDatabase: string
  readonly projectionDatabase: string
}

const replicaProbes = new Map<string, ReplicaProbe>()

const requireReplica = (label: string) =>
  requireEntry(replicaProbes, label, "replica")

/** Offline replica platform adapter: journal/identity read the real stores. */
const replicaPlatform = (origin: string): ReplicaPlatform => {
  const account = makePlatform(origin)
  const { protocol: _protocol, remote: _remote, ...rest } = account
  return {
    ...rest,
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
  }
}

const openReplicaProgram = (label: string) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const userId = label
    const platform = replicaPlatform(window.location.origin)
    const context = yield* Layer.buildWithScope(
      BookmarkProjectionReplica.layer(
        Layer.succeed(BrowserReplica.Owner, { userId, platform }),
      ),
      scope,
    )
    const space = yield* Context.get(context, BrowserReplica.Service).space(
      BookmarksDescriptor.resource.make(userId),
    )
    const projection = Context.get(context, MaterializedBookmarks)
    const journalDatabase = platform.resolveAddress(
      BookmarksDescriptor.resource.journalDatabase(userId),
    ).database
    const projectionDatabase = platform.resolveAddress("projection").database
    replicaProbes.set(label, {
      scope,
      userId,
      space,
      projection,
      journalDatabase,
      projectionDatabase,
    })
    return { journalDatabase, projectionDatabase }
  })

export const openReplicaProbe = async (label: string) =>
  Effect.runPromise(openReplicaProgram(label))

const replicaProbeJournalCount = (probe: ReplicaProbe) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      localProjection.journal(probe.journalDatabase),
      scope,
    )
    const journal = Context.get(context, EventJournal.EventJournal)
    const count = (yield* journal.entries).length
    yield* Scope.close(scope, Exit.void)
    return count
  })

export const replicaMutateProbe = async (
  label: string,
  id: string,
  msecs: number,
) => {
  const probe = requireReplica(label)
  const program = Effect.gen(function* () {
    yield* probe.space.mutate(
      WriteBookmark,
      BookmarkRow.set({ characterId: id, createdAt: new Date(msecs) }).payload,
    )
    const rows = yield* probe.space.query(ReadBookmarks, undefined)
    return {
      rows: rowsOf(rows.values()),
      journalEntries: yield* replicaProbeJournalCount(probe),
    }
  })
  return Effect.runPromise(program)
}

export const replicaResetProbe = async (label: string) => {
  const probe = requireReplica(label)
  const program = Effect.gen(function* () {
    const result = yield* Effect.exit(probe.projection.reset)
    const status = yield* probe.projection.status
    return {
      outcome: Exit.isSuccess(result) ? result.value : null,
      errorTag: Exit.isSuccess(result) ? undefined : errorTagOf(result.cause),
      status: status._tag,
      reason: status._tag === "blocked" ? status.reason._tag : undefined,
    }
  })
  return Effect.runPromise(program)
}

/** The live local write must die before the journal insert while pending. */
export const replicaPendingMutationProbe = async (
  label: string,
  id: string,
) => {
  const probe = requireReplica(label)
  const program = Effect.gen(function* () {
    const before = yield* replicaProbeJournalCount(probe)
    const mutation = yield* Effect.exit(
      probe.space.mutate(
        WriteBookmark,
        BookmarkRow.set({
          characterId: id,
          createdAt: new Date(99),
        }).payload,
      ),
    )
    const after = yield* replicaProbeJournalCount(probe)
    const defect = Exit.isFailure(mutation)
      ? Cause.findDefect(mutation.cause)
      : undefined
    return {
      mutationFailed: Exit.isFailure(mutation),
      defectTag:
        defect !== undefined && defect._tag === "Success"
          ? String((defect.success as { _tag?: unknown })._tag)
          : undefined,
      before,
      after,
    }
  })
  return Effect.runPromise(program)
}

export const replicaReadProbe = async (label: string) => {
  const probe = requireReplica(label)
  const program = Effect.gen(function* () {
    const status = yield* probe.projection.status
    const read = yield* Effect.exit(probe.space.query(ReadBookmarks, undefined))
    return {
      status: status._tag,
      reason: status._tag === "blocked" ? status.reason._tag : undefined,
      blocked: Exit.isFailure(read),
      rows: Exit.isSuccess(read) ? rowsOf(read.value.values()) : [],
    }
  })
  return Effect.runPromise(program)
}

export const closeReplicaProbe = async (label: string) => {
  const probe = replicaProbes.get(label)
  if (probe === undefined) return false
  replicaProbes.delete(label)
  await Effect.runPromise(Scope.close(probe.scope, Exit.void))
  return true
}

/** Close every owner, consume the marker, then reopen and read. */
export const replicaResumeProbe = async (label: string) => {
  const closed = await closeReplicaProbe(label)
  const storage = await localStorageService()
  const journalDatabase = BookmarksDescriptor.resource.journalDatabase(label)
  const consumed = await Effect.runPromise(
    Effect.gen(function* () {
      const exit = yield* Effect.exit(
        discardIfScheduled(journalDatabase, storage),
      )
      const keys = yield* keyState(storage, journalDatabase)
      return { ok: Exit.isSuccess(exit), ...keys }
    }),
  )
  await Effect.runPromise(openReplicaProgram(label))
  const probe = requireReplica(label)
  const reopened = await Effect.runPromise(
    Effect.gen(function* () {
      // The query starts the projection; recovery completes on the new journal.
      const read = yield* Effect.exit(
        probe.space.query(ReadBookmarks, undefined),
      )
      const status = yield* probe.projection.status
      return {
        status: status._tag,
        rows: Exit.isSuccess(read) ? rowsOf(read.value.values()) : [],
      }
    }),
  )
  return { closed, consumed, reopened }
}

// --- Explicit P03b v2 -> v3 additive reset-store migration ------------------

// A genuine native v2 database: the real v1 -> v2 chain, without the P03b v3
// step, so the upgrade under test is exactly the additive reset store.
const v2ProjectionSchema = IndexedDbDatabase.make(
  IndexedDbVersion.make(BookmarkProjectionTable, LegacyProgressTable),
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(BookmarkProjectionTable.tableName)
      yield* api.createObjectStore(LegacyProgressTable.tableName)
      yield* api.createIndex(LegacyProgressTable.tableName, "byNamespace")
    }),
).add(BookmarkProjectionVersionV2, (fromApi, toApi) =>
  Effect.gen(function* () {
    yield* fromApi.from(LegacyProgressTable.tableName).clear
    yield* toApi.createObjectStore(ProjectionMetaTable.tableName)
  }),
)

/** Stage a real P03a v2 database with a complete, non-rebuild identity. */
export const runV2StageProbe = async (label: string) => {
  const journalDatabase = `p03b-v2-journal-${label}`
  const database = `p03b-v2-projection-${label}`
  const storeId = EventLogMessage.StoreId.make(`bookmarks:v2-${label}`)
  const program = Effect.gen(function* () {
    const journalScope = yield* Scope.make()
    const journalContext = yield* Layer.buildWithScope(
      localProjection.journal(journalDatabase),
      journalScope,
    )
    const journal = Context.get(journalContext, EventJournal.EventJournal)
    yield* writeCrashEntries(journal, [{ characterId: "fox", msecs: 1 }])
    const entry = (yield* journal.entries)[0]!
    yield* Scope.close(journalScope, Exit.void)

    yield* Effect.gen(function* () {
      const qb = yield* v2ProjectionSchema.getQueryBuilder
      yield* qb
        .from(BookmarkProjectionTable.tableName)
        .upsert({ characterId: "fox", createdAt: new Date(1) })
      yield* qb.from(ProgressTable.tableName).upsert({
        namespace: storeId,
        entryId: entry.idString,
        event: BookmarkRow.tag,
        primaryKey: "fox",
        appliedAt: 1,
      })
      yield* qb.from(ProjectionMetaTable.tableName).upsert({
        namespace: storeId,
        binding: bindingToken({ database, journalDatabase, storeId }),
        generation: "v2-generation",
        schemaVersion: 2,
        rowCount: 1,
        rowDigest: digestRows([["fox", 1]]),
        updatedAt: 1,
      })
    }).pipe(
      Effect.provide(
        v2ProjectionSchema
          .layer(database)
          .pipe(Layer.provide(IndexedDb.layerWindow)),
      ),
      Effect.orDie,
    )
    return { journalEntries: 1, database }
  })
  return Effect.runPromise(program)
}

/** Open v3 and assert the additive control store does not rebuild v2 rows. */
export const runV2UpgradeProbe = async (label: string) => {
  const journalDatabase = `p03b-v2-journal-${label}`
  const database = `p03b-v2-projection-${label}`
  const storeId = EventLogMessage.StoreId.make(`bookmarks:v2-${label}`)
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const storageContext = yield* Layer.buildWithScope(
      BrowserKeyValueStore.layerLocalStorage,
      scope,
    )
    const storage = Context.get(storageContext, KeyValueStore.KeyValueStore)
    const projection = yield* makeProjection(
      BookmarkProjectionDomain,
      probeOptions(database, journalDatabase, storeId, storage),
    ).pipe(Effect.provideService(Scope.Scope, scope))
    const rows = yield* projection.read
    const status = yield* projection.status
    const inspected = yield* inspectProjection(database, storeId)
    yield* Scope.close(scope, Exit.void)
    return {
      rows: rowsOf(rows),
      status: status._tag,
      appliedEntries: status._tag === "ready" ? status.appliedEntries : -1,
      generation: inspected.meta[0]?.generation,
      ledger: inspected.ledger.length,
      reset: inspected.reset.length,
    }
  })
  return Effect.runPromise(program)
}
