import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbQueryBuilder,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import * as BrowserKeyValueStore from "@effect/platform-browser/BrowserKeyValueStore"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import type * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import {
  BookmarkProjectionDomain,
  BookmarkProjectionTable,
  MaterializedBookmarks,
} from "../src/bookmarks/BookmarkProjection.ts"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BookmarksReplica from "../src/bookmarks/BookmarksReplica.ts"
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
  makeProjectionDatabase,
  type ProjectionDatabase,
} from "../src/replication/ProjectionDatabase.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"
import {
  AccountProjection,
  AccountProjectionSchema,
  AccountProjectionVersion,
  AccountProjectionVersionV2,
  LegacyBookmarkTable,
  LegacyProgressTable,
  makeAccountProjection,
} from "../src/sync/AccountProjection.ts"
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

/** One lazy owner for the probe's real-browser account projection database. */
const projectionOwner = (database: string) =>
  makeProjectionDatabase({
    database,
    schema: AccountProjectionSchema,
    indexedDb: IndexedDb.layerWindow,
  })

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
      database: yield* projectionOwner(database),
      journalDatabase,
      storeId: EventLogMessage.StoreId.make(storeId),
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

    // Awaited post-commit materialization, the path the production mutation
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

/** Test-only native versions above the account projection schema. */
const featureTable = IndexedDbTable.make({
  name: "p03c-feature",
  schema: Schema.Struct({ namespace: Schema.String, id: Schema.String }),
  keyPath: ["namespace", "id"],
})
const p03cV5Version = IndexedDbVersion.make(
  BookmarkProjectionTable.definition,
  ProgressTable,
  ProjectionMetaTable,
  ProjectionResetTable,
  featureTable,
)
const p03cV5Schema = AccountProjectionSchema.add(
  p03cV5Version,
  (_from, toApi) => toApi.createObjectStore(featureTable.tableName),
)
const p03cNextTable = IndexedDbTable.make({
  name: "p03c-next",
  schema: Schema.Struct({ id: Schema.String }),
  keyPath: "id",
})
const p03cV6Version = IndexedDbVersion.make(
  BookmarkProjectionTable.definition,
  ProgressTable,
  ProjectionMetaTable,
  ProjectionResetTable,
  featureTable,
  p03cNextTable,
)
const p03cV6Schema = p03cV5Schema.add(p03cV6Version, (_from, toApi) =>
  toApi.createObjectStore(p03cNextTable.tableName),
)

const p03cSchema = (version: 5 | 6) =>
  version === 5 ? p03cV5Schema : p03cV6Schema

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
    const qb = yield* AccountProjectionSchema.getQueryBuilder
    return {
      rows: yield* BookmarkProjectionTable.read(
        qb,
        EventLogMessage.StoreId.make(storeId),
      ),
      progress: yield* qb
        .from(ProgressTable.tableName)
        .select("byNamespace")
        .equals(storeId),
    }
  }).pipe(
    Effect.provide(
      AccountProjectionSchema.layer(database).pipe(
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
      database: yield* projectionOwner(database),
      journalDatabase,
      storeId: EventLogMessage.StoreId.make(storeId),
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
) =>
  Effect.map(projectionOwner(database), (owner) => ({
    database: owner,
    journalDatabase,
    storeId,
    journal: localProjection.journal,
  }))

const withProjectionSchema = <A, E>(
  database: string,
  f: (
    qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<
      typeof AccountProjectionVersion
    >,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const qb = yield* AccountProjectionSchema.getQueryBuilder
    return yield* f(qb)
  }).pipe(
    Effect.provide(
      AccountProjectionSchema.layer(database).pipe(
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
        rows: yield* BookmarkProjectionTable.read(qb, storeId),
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
        rows: yield* BookmarkProjectionTable.read(qb, storeId),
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
      yield* projectionOptions(database, journalDatabase, storeId),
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
  const program = Effect.gen(function* () {
    const firstScope = yield* Scope.make()
    const first = yield* makeProjection(BookmarkProjectionDomain, {
      ...(yield* projectionOptions(database, journalDatabase, storeId).pipe(
        Effect.provideService(Scope.Scope, firstScope),
      )),
    }).pipe(Effect.provideService(Scope.Scope, firstScope))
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
        store.delete([String(storeId), "fox"]),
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
    const second = yield* makeProjection(BookmarkProjectionDomain, {
      ...(yield* projectionOptions(database, journalDatabase, storeId).pipe(
        Effect.provideService(Scope.Scope, secondScope),
      )),
    }).pipe(Effect.provideService(Scope.Scope, secondScope))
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
  IndexedDbVersion.make(LegacyBookmarkTable, LegacyProgressTable),
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(LegacyBookmarkTable.tableName)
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
        .from(LegacyBookmarkTable.tableName)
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
    const projection = yield* makeProjection(BookmarkProjectionDomain, {
      ...(yield* projectionOptions(database, journalDatabase, storeId).pipe(
        Effect.provideService(Scope.Scope, projectionScope),
      )),
    }).pipe(Effect.provideService(Scope.Scope, projectionScope))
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
) =>
  Effect.map(
    projectionOptions(database, journalDatabase, storeId),
    (options) => ({
      ...options,
      resetGate: discardGate(
        replicaAddressForDatabase(journalDatabase),
        storage,
      ),
    }),
  )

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
      yield* probeOptions(
        options.database,
        options.journalDatabase,
        options.storeId,
        storage,
      ).pipe(Effect.provideService(Scope.Scope, scope)),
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

// --- Replica probes: real pre-commit write gate ---------------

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
    const projectionDatabase = platform.resolveAddress("projection").database
    const context = yield* Layer.buildWithScope(
      BookmarksReplica.layer(
        Layer.succeed(BrowserReplica.Owner, { userId, platform }),
      ).pipe(
        Layer.provide(
          Layer.effect(
            AccountProjection,
            makeAccountProjection({
              database: projectionDatabase,
              indexedDb: IndexedDb.layerWindow,
            }).pipe(Effect.provideService(Scope.Scope, scope)),
          ),
        ),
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

// --- Explicit P03a v2 -> P03c v4 namespaced account-schema migration --------

// A genuine native v2 database: the real v1 -> v2 chain, without the P03b v3
// step, so the upgrade under test is exactly the namespaced account store.
const v2ProjectionSchema = IndexedDbDatabase.make(
  IndexedDbVersion.make(LegacyBookmarkTable, LegacyProgressTable),
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(LegacyBookmarkTable.tableName)
      yield* api.createObjectStore(LegacyProgressTable.tableName)
      yield* api.createIndex(LegacyProgressTable.tableName, "byNamespace")
    }),
).add(AccountProjectionVersionV2, (fromApi, toApi) =>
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
        .from(LegacyBookmarkTable.tableName)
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

/** Open v4 and assert the namespaced store rebuilds only derived v2 rows. */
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
      yield* probeOptions(database, journalDatabase, storeId, storage).pipe(
        Effect.provideService(Scope.Scope, scope),
      ),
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

// ---------------------------------------------------------------------------
// P03c: one account owner, versionchange/reload policy, and same-table
// per-resource isolation with real Chromium IndexedDB.
// ---------------------------------------------------------------------------

interface LifecycleSession {
  readonly scope: Scope.Closeable
  readonly owner: ProjectionDatabase<typeof AccountProjectionVersion>
  readonly projection: ProjectionService<Bookmark>
}

const lifecycleSessions = new Map<string, LifecycleSession>()
const higherSessions = new Map<string, Scope.Closeable>()
const legacyConnections = new Map<string, Scope.Closeable>()

const lifecycleDatabase = (label: string) => `p03c-lifecycle-${label}`
const lifecycleJournal = (label: string) => `p03c-lifecycle-journal-${label}`
const lifecycleStore = (label: string) =>
  EventLogMessage.StoreId.make(`bookmarks:lifecycle-${label}`)

const outcomeTagOf = (exit: Exit.Exit<unknown, unknown>): string => {
  if (Exit.isSuccess(exit)) return "success"
  const typed = Cause.findErrorOption(exit.cause)
  if (typed._tag === "Some")
    return String((typed.value as { readonly _tag?: unknown })._tag)
  const defect = Cause.findDefect(exit.cause)
  if (defect._tag === "Success")
    return String((defect.success as { readonly _tag?: unknown })._tag)
  return "cause"
}

const deleteDatabaseProbe = (name: string) =>
  Effect.callback<"deleted" | "blocked" | "error">((resume) => {
    const request = indexedDB.deleteDatabase(name)
    request.onsuccess = () => resume(Effect.succeed("deleted"))
    request.onblocked = () => resume(Effect.succeed("blocked"))
    request.onerror = () => resume(Effect.succeed("error"))
  })

/** Open the account owner at the shipped schema and write one bookmark. */
export const openLifecycleProbe = async (label: string) => {
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const storageContext = yield* Layer.buildWithScope(
      BrowserKeyValueStore.layerLocalStorage,
      scope,
    )
    const storage = Context.get(storageContext, KeyValueStore.KeyValueStore)
    const journalDatabase = lifecycleJournal(label)
    const journalContext = yield* Layer.buildWithScope(
      localProjection.journal(journalDatabase),
      scope,
    )
    const journal = Context.get(journalContext, EventJournal.EventJournal)
    const owner = yield* projectionOwner(lifecycleDatabase(label)).pipe(
      Effect.provideService(Scope.Scope, scope),
    )
    const projection = yield* makeProjection(BookmarkProjectionDomain, {
      database: owner,
      journalDatabase,
      storeId: lifecycleStore(label),
      journal: localProjection.journal,
      resetGate: discardGate(
        replicaAddressForDatabase(journalDatabase),
        storage,
      ),
    }).pipe(Effect.provideService(Scope.Scope, scope))
    yield* projection.started
    yield* writeCrashEntries(journal, [{ characterId: "fox", msecs: 1 }])
    yield* projection.reconcile
    lifecycleSessions.set(label, {
      scope,
      owner,
      projection,
    })
    const status = yield* projection.status
    const session = yield* owner.session
    const read = yield* Effect.exit(projection.read)
    return {
      status: status._tag,
      session: session._tag,
      rows: Exit.isSuccess(read)
        ? read.value.map((row) => row.characterId)
        : [],
    }
  })
  return Effect.runPromise(program)
}

export const lifecycleStateProbe = async (label: string) => {
  const session = requireEntry(lifecycleSessions, label, "lifecycle")
  const program = Effect.gen(function* () {
    const status = yield* session.projection.status
    const read = yield* Effect.exit(session.projection.read)
    const owner = yield* session.owner.session
    return {
      status: status._tag,
      reason: status._tag === "reloadRequired" ? status.reason._tag : undefined,
      newVersion:
        status._tag === "reloadRequired" &&
        status.reason._tag === "VersionChange"
          ? status.reason.newVersion
          : undefined,
      session: owner._tag,
      readTag: outcomeTagOf(read),
      rows: Exit.isSuccess(read)
        ? read.value.map((row) => ({
            id: row.characterId,
            createdAt: row.createdAt.getTime(),
          }))
        : [],
    }
  })
  return Effect.runPromise(program)
}

export const closeLifecycleProbe = async (label: string) => {
  const session = lifecycleSessions.get(label)
  if (session === undefined) return false
  lifecycleSessions.delete(label)
  await Effect.runPromise(Scope.close(session.scope, Exit.void))
  return true
}

/** Open a test-only higher version through the guarded account owner. */
export const openHigherLifecycleProbe = async (
  label: string,
  version: 5 | 6,
) => {
  const key = `${label}:${version}`
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const owner = yield* makeProjectionDatabase({
      database: lifecycleDatabase(label),
      schema: p03cSchema(version),
      indexedDb: IndexedDb.layerWindow,
    }).pipe(Effect.provideService(Scope.Scope, scope))
    const result = yield* Effect.exit(owner.acquire)
    const session = yield* owner.session
    higherSessions.set(key, scope)
    return {
      ok: Exit.isSuccess(result),
      tag: outcomeTagOf(result),
      session: session._tag,
      reason:
        session._tag === "ReloadRequired" ? session.reason._tag : undefined,
    }
  })
  return Effect.runPromise(program)
}

export const closeHigherLifecycleProbe = async (
  label: string,
  version: 5 | 6,
) => {
  const key = `${label}:${version}`
  const scope = higherSessions.get(key)
  if (scope === undefined) return false
  higherSessions.delete(key)
  await Effect.runPromise(Scope.close(scope, Exit.void))
  return true
}

/** Hold a v4 connection with no versionchange handler (older deployed code). */
export const openLegacyConnectionProbe = async (label: string) => {
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      AccountProjectionSchema.layer(lifecycleDatabase(label)).pipe(
        Layer.provide(IndexedDb.layerWindow),
      ),
      scope,
    )
    // Hold the connection outside any Effect.provide scope.
    yield* AccountProjectionSchema.getQueryBuilder.pipe(
      Effect.provideService(
        IndexedDbDatabase.IndexedDbDatabase,
        Context.get(context, IndexedDbDatabase.IndexedDbDatabase),
      ),
    )
    legacyConnections.set(label, scope)
    return true
  })
  return Effect.runPromise(program)
}

export const closeLegacyConnectionProbe = async (label: string) => {
  const scope = legacyConnections.get(label)
  if (scope === undefined) return false
  legacyConnections.delete(label)
  await Effect.runPromise(Scope.close(scope, Exit.void))
  return true
}

const memoryResetGate = () => {
  let scheduled = false
  return {
    gate: {
      request: Effect.sync(() => {
        scheduled = true
      }),
      scheduled: Effect.sync(() => scheduled),
    },
    complete: () => {
      scheduled = false
    },
  }
}

/** Two independent resources on one physical row table, reset/rebuild in A. */
export const runIsolationProbe = async (label: string) => {
  const database = `p03c-isolation-${label}`
  const journalDatabaseA = `p03c-isolation-journal-a-${label}`
  const journalDatabaseB = `p03c-isolation-journal-b-${label}`
  const storeA = EventLogMessage.StoreId.make(`bookmarks:isolation-a-${label}`)
  const storeB = EventLogMessage.StoreId.make(`bookmarks:isolation-b-${label}`)
  const reset = memoryResetGate()
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const journalA = yield* Effect.map(
      Layer.buildWithScope(localProjection.journal(journalDatabaseA), scope),
      (context) => Context.get(context, EventJournal.EventJournal),
    )
    const journalB = yield* Effect.map(
      Layer.buildWithScope(localProjection.journal(journalDatabaseB), scope),
      (context) => Context.get(context, EventJournal.EventJournal),
    )
    const owner = yield* projectionOwner(database).pipe(
      Effect.provideService(Scope.Scope, scope),
    )
    const a = yield* makeProjection(BookmarkProjectionDomain, {
      database: owner,
      journalDatabase: journalDatabaseA,
      storeId: storeA,
      journal: localProjection.journal,
      resetGate: reset.gate,
    }).pipe(Effect.provideService(Scope.Scope, scope))
    const b = yield* makeProjection(BookmarkProjectionDomain, {
      database: owner,
      journalDatabase: journalDatabaseB,
      storeId: storeB,
      journal: localProjection.journal,
    }).pipe(Effect.provideService(Scope.Scope, scope))
    yield* writeCrashEntries(journalA, [{ characterId: "fox", msecs: 1 }])
    yield* writeCrashEntries(journalB, [{ characterId: "bear", msecs: 2 }])
    yield* a.reconcile
    yield* b.reconcile

    // Corrupt only A's derived rows through a second real connection.
    yield* withProjectionSchema(database, (qb) =>
      BookmarkProjectionTable.clear(qb, storeA).pipe(Effect.orDie),
    )
    yield* a.reconcile
    const afterRebuild = {
      a: (yield* a.read).map((row) => row.characterId),
      b: (yield* b.read).map((row) => row.characterId),
    }

    const resetOutcome = yield* a.reset
    const fencedA = yield* Effect.exit(a.read)
    const resetRows = yield* withProjectionSchema(database, (qb) =>
      BookmarkProjectionTable.read(qb, storeA),
    )
    const resetRowsB = yield* withProjectionSchema(database, (qb) =>
      BookmarkProjectionTable.read(qb, storeB),
    )
    // Resource B keeps materializing while resource A is reset-pending.
    yield* writeCrashEntries(journalB, [{ characterId: "wolf", msecs: 3 }])
    yield* b.reconcile
    const bAfter = (yield* b.read).map((row) => row.characterId).sort()
    const bStatus = (yield* b.status)._tag
    const databases = yield* Effect.promise(
      () => indexedDB.databases?.() ?? Promise.resolve([]),
    )
    yield* Scope.close(scope, Exit.void)
    return {
      afterRebuild,
      resetOutcome,
      fencedA: outcomeTagOf(fencedA),
      resetRowsA: resetRows.map((row) => row.characterId),
      resetRowsB: resetRowsB.map((row) => row.characterId),
      bAfter,
      bStatus,
      databasePresent: databases.some((entry) => entry.name === database),
    }
  })
  return Effect.runPromise(program)
}

/** Account A disposes its owner; account B works; A journal keys survive. */
export const runAccountSwitchProbe = async (label: string) => {
  const databaseA = `p03c-switch-a-${label}`
  const databaseB = `p03c-switch-b-${label}`
  const journalDatabaseA = `p03c-switch-journal-a-${label}`
  const journalDatabaseB = `p03c-switch-journal-b-${label}`
  const storeA = EventLogMessage.StoreId.make(`bookmarks:switch-a-${label}`)
  const storeB = EventLogMessage.StoreId.make(`bookmarks:switch-b-${label}`)
  const storage = window.localStorage
  const addressA = replicaAddressForDatabase(journalDatabaseA)
  storage.setItem(addressA.remoteIdKey, "checkpoint-a")
  storage.setItem(addressA.discardKey, "pending-a")
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const journalA = yield* Effect.map(
      Layer.buildWithScope(localProjection.journal(journalDatabaseA), scope),
      (context) => Context.get(context, EventJournal.EventJournal),
    )
    const ownerA = yield* projectionOwner(databaseA).pipe(
      Effect.provideService(Scope.Scope, scope),
    )
    const projectionA = yield* makeProjection(BookmarkProjectionDomain, {
      database: ownerA,
      journalDatabase: journalDatabaseA,
      storeId: storeA,
      journal: localProjection.journal,
    }).pipe(Effect.provideService(Scope.Scope, scope))
    yield* writeCrashEntries(journalA, [{ characterId: "fox", msecs: 1 }])
    yield* projectionA.reconcile
    const aRows = (yield* projectionA.read).map((row) => row.characterId)
    yield* Scope.close(scope, Exit.void)
    const sessionAfterDispose = yield* ownerA.session

    const deleteResult = yield* deleteDatabaseProbe(databaseA)

    const scopeB = yield* Scope.make()
    const journalB = yield* Effect.map(
      Layer.buildWithScope(localProjection.journal(journalDatabaseB), scopeB),
      (context) => Context.get(context, EventJournal.EventJournal),
    )
    const ownerB = yield* projectionOwner(databaseB).pipe(
      Effect.provideService(Scope.Scope, scopeB),
    )
    const projectionB = yield* makeProjection(BookmarkProjectionDomain, {
      database: ownerB,
      journalDatabase: journalDatabaseB,
      storeId: storeB,
      journal: localProjection.journal,
    }).pipe(Effect.provideService(Scope.Scope, scopeB))
    yield* writeCrashEntries(journalB, [{ characterId: "bear", msecs: 2 }])
    yield* projectionB.reconcile
    const bRows = (yield* projectionB.read).map((row) => row.characterId)
    yield* Scope.close(scopeB, Exit.void)
    return {
      aRows,
      bRows,
      sessionAfterDispose: sessionAfterDispose._tag,
      deleteResult,
      checkpointKept: storage.getItem(addressA.remoteIdKey) === "checkpoint-a",
      pendingKept: storage.getItem(addressA.discardKey) === "pending-a",
      databasesDiffer: databaseA !== databaseB,
    }
  })
  return Effect.runPromise(program)
}

/** A data-level repair leaves the native database and journal intact. */
export const runDataRepairProbe = async (label: string) => {
  const database = `p03c-repair-${label}`
  const journalDatabase = `p03c-repair-journal-${label}`
  const storeId = EventLogMessage.StoreId.make(`bookmarks:repair-${label}`)
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const journal = yield* Effect.map(
      Layer.buildWithScope(localProjection.journal(journalDatabase), scope),
      (context) => Context.get(context, EventJournal.EventJournal),
    )
    const owner = yield* projectionOwner(database).pipe(
      Effect.provideService(Scope.Scope, scope),
    )
    const projection = yield* makeProjection(BookmarkProjectionDomain, {
      database: owner,
      journalDatabase,
      storeId,
      journal: localProjection.journal,
    }).pipe(Effect.provideService(Scope.Scope, scope))
    yield* writeCrashEntries(journal, [{ characterId: "fox", msecs: 1 }])
    yield* projection.reconcile
    // Corrupt the derived identity row through another real connection.
    yield* withProjectionSchema(database, (qb) =>
      Effect.callback<void, Error>((resume) => {
        const tx = qb.database.current.transaction(
          [ProjectionMetaTable.tableName],
          "readwrite",
        )
        tx.objectStore(ProjectionMetaTable.tableName).put({
          namespace: String(storeId),
        })
        tx.oncomplete = () => resume(Effect.void)
        tx.onerror = () =>
          resume(Effect.fail(tx.error ?? new Error("raw put failed")))
      }),
    )
    const repaired = yield* projection.repair({
      binding: bindingToken({ database, journalDatabase, storeId }),
    })
    const rows = (yield* projection.read).map((row) => row.characterId)
    const journalEntries = (yield* journal.entries).length
    const databases = yield* Effect.promise(
      () => indexedDB.databases?.() ?? Promise.resolve([]),
    )
    yield* Scope.close(scope, Exit.void)
    return {
      repaired: repaired._tag,
      rows,
      journalEntries,
      databasePresent: databases.some((entry) => entry.name === database),
    }
  })
  return Effect.runPromise(program)
}

// ---------------------------------------------------------------------------
// P03c review: owner disposal while the first native open is still pending.
// Scheduling is injected through a public IDB factory facade; this is not an
// OS crash, power loss, or real "blocked" arbitration claim.
// ---------------------------------------------------------------------------

interface FacadeRequest extends EventTarget {
  result: IDBDatabase | undefined
  error: DOMException | null
  transaction: IDBTransaction | null
  onblocked: ((event: Event) => void) | null
  onerror: ((event: Event) => void) | null
  onupgradeneeded: ((event: Event) => void) | null
  onsuccess: ((event: Event) => void) | null
}

const makePendingRequestFacade = () => {
  class FakeRequest extends EventTarget implements FacadeRequest {
    result: IDBDatabase | undefined = undefined
    error: DOMException | null = null
    transaction: IDBTransaction | null = null
    onblocked: ((event: Event) => void) | null = null
    onerror: ((event: Event) => void) | null = null
    onupgradeneeded: ((event: Event) => void) | null = null
    onsuccess: ((event: Event) => void) | null = null
    dispatch(type: string, details: Record<string, unknown> = {}) {
      const event = new Event(type)
      Object.defineProperty(event, "target", { value: this })
      Object.assign(event, details)
      const handler = (this as unknown as Record<string, unknown>)[`on${type}`]
      if (typeof handler === "function") handler.call(this, event)
      this.dispatchEvent(event)
    }
  }
  const pending: Array<{
    readonly name: string
    readonly version: number | undefined
    readonly fake: FakeRequest
  }> = []
  const closes = { count: 0 }
  const factory = {
    open: (name: string, version?: number) => {
      const fake = new FakeRequest()
      pending.push({ name, version, fake })
      return fake as unknown as IDBOpenDBRequest
    },
    deleteDatabase: (name: string) => indexedDB.deleteDatabase(name),
    cmp: (first: IDBValidKey, second: IDBValidKey) =>
      indexedDB.cmp(first, second),
    databases: () => Promise.resolve([]),
  } as unknown as IDBFactory
  const wrapClose = (db: IDBDatabase) => {
    const close = db.close.bind(db)
    db.close = () => {
      closes.count += 1
      close()
    }
  }
  const release = () => {
    const next = pending.shift()
    if (next === undefined) return
    const real =
      next.version === undefined
        ? indexedDB.open(next.name)
        : indexedDB.open(next.name, next.version)
    real.onupgradeneeded = (event) => {
      next.fake.result = real.result
      next.fake.transaction = real.transaction
      wrapClose(real.result)
      next.fake.dispatch("upgradeneeded", {
        oldVersion: event.oldVersion,
        newVersion: event.newVersion,
      })
    }
    real.onsuccess = () => {
      next.fake.result = real.result
      next.fake.transaction = null
      next.fake.dispatch("success")
    }
    real.onerror = () => {
      next.fake.error = real.error
      next.fake.dispatch("error")
    }
    real.onblocked = () => {
      next.fake.dispatch("blocked")
    }
  }
  return { factory, closes, release }
}

export const runPendingReleaseProbe = async (label: string) => {
  const database = `p03c-pending-release-${label}`
  const facade = makePendingRequestFacade()
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const owner = yield* makeProjectionDatabase({
      database,
      schema: AccountProjectionSchema,
      indexedDb: Layer.succeed(
        IndexedDb.IndexedDb,
        IndexedDb.make({ indexedDB: facade.factory, IDBKeyRange }),
      ),
    }).pipe(Effect.provideService(Scope.Scope, scope))
    const waiter = yield* Effect.forkChild(owner.acquire)
    // Wait until the owner publishes Opening, then dispose it while the native
    // open request is still pending.
    yield* Effect.retry(
      Effect.flatMap(owner.session, (session) =>
        session._tag === "Opening"
          ? Effect.void
          : Effect.fail("owner not opening"),
      ),
      { schedule: Schedule.spaced("10 millis"), times: 100 },
    )
    yield* Scope.close(scope, Exit.void)
    const sessionAfterDispose = yield* owner.session
    const acquire = yield* owner.acquire.pipe(
      Effect.exit,
      Effect.timeoutOption("500 millis"),
    )
    const waiterSettled = yield* Fiber.await(waiter).pipe(
      Effect.timeoutOption("500 millis"),
    )
    // Release the actual native request only after disposal.
    facade.release()
    yield* Effect.retry(
      Effect.sync(() => facade.closes.count > 0).pipe(
        Effect.flatMap((closed) =>
          closed ? Effect.void : Effect.fail("late connection not closed"),
        ),
      ),
      { schedule: Schedule.spaced("10 millis"), times: 100 },
    )
    const deleteResult = yield* deleteDatabaseProbe(database)
    return {
      sessionAfterDispose: sessionAfterDispose._tag,
      acquire: acquire._tag === "None" ? "hung" : outcomeTagOf(acquire.value),
      waiter:
        waiterSettled._tag === "None"
          ? "hung"
          : outcomeTagOf(waiterSettled.value),
      lateConnectionClosed: facade.closes.count > 0,
      deleteResult,
      sessionAfterLate: (yield* owner.session)._tag,
    }
  })
  return Effect.runPromise(program)
}

// ---------------------------------------------------------------------------
// P04: cross-tab reactivity on the real registry and projection hint channel.
// Production bookmarks remain on the in-memory replica; this probe builds the
// persistent graph in each page.
// ---------------------------------------------------------------------------

interface ReactiveProbe {
  readonly scope: Scope.Closeable
  readonly projection: ProjectionService<Bookmark>
  readonly journalDatabase: string
  readonly projectionDatabase: string
  readonly registry: AtomRegistry.AtomRegistry
  readonly atom: Atom.Atom<
    AsyncResult.AsyncResult<ReadonlyMap<string, Bookmark>, unknown>
  >
  readonly write: Atom.Writable<
    AsyncResult.AsyncResult<Bookmark, unknown>,
    unknown
  >
  readonly atomUpdates: { count: number }
  readonly unsubscribe: () => void
}

const reactiveProbes = new Map<string, ReactiveProbe>()

const requireReactive = (label: string) =>
  requireEntry(reactiveProbes, label, "reactive")

const reactiveStoreId = (label: string) =>
  BookmarksDescriptor.resource.make(label)

const reactiveAtomValue = (probe: ReactiveProbe) =>
  probe.registry.get(probe.atom) as AsyncResult.AsyncResult<
    ReadonlyMap<string, Bookmark>,
    unknown
  >

const reactiveRows = (probe: ReactiveProbe) => {
  const value = reactiveAtomValue(probe)
  return value._tag === "Success" ? rowsOf(value.value.values()) : []
}

const waitReactiveSuccess = (probe: ReactiveProbe) =>
  Effect.retry(
    Effect.suspend(() =>
      reactiveAtomValue(probe)._tag === "Success"
        ? Effect.void
        : Effect.fail("not ready"),
    ),
    { schedule: Schedule.spaced("10 millis"), times: 400 },
  )

/** Wait for the mounted atom to reflect the committed row set. */
const waitReactiveRows = (
  probe: ReactiveProbe,
  predicate: (rows: ReadonlyArray<ProbeRow>) => boolean,
) =>
  Effect.retry(
    Effect.suspend(() =>
      predicate(reactiveRows(probe)) ? Effect.void : Effect.fail("not applied"),
    ),
    { schedule: Schedule.spaced("10 millis"), times: 400 },
  )

export const openReactiveProbe = async (label: string) => {
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const platform = replicaPlatform(window.location.origin)
    const projectionDatabase = platform.resolveAddress("projection").database
    const layer = BookmarksReplica.layer(
      Layer.succeed(BrowserReplica.Owner, { userId: label, platform }),
    ).pipe(
      Layer.provide(
        Layer.effect(
          AccountProjection,
          makeAccountProjection({
            database: projectionDatabase,
            indexedDb: IndexedDb.layerWindow,
          }).pipe(Effect.provideService(Scope.Scope, scope)),
        ),
      ),
    )
    const context = yield* Layer.buildWithScope(layer, scope)
    const projection = Context.get(context, MaterializedBookmarks)
    // Reuse the already-built replica context so the atom and the recheck/
    // status service observe the same instance.
    const graph = ReplicaAtom.make(Layer.succeedContext(context))
    const registry = AtomRegistry.make()
    const atom = graph.query(reactiveStoreId(label), ReadBookmarks)(undefined)
    const atomUpdates = { count: 0 }
    const unsubscribe = registry.subscribe(atom, () => {
      atomUpdates.count += 1
    })
    registry.mount(atom)
    const write = graph.mutation(reactiveStoreId(label), WriteBookmark)
    const journalDatabase = platform.resolveAddress(
      BookmarksDescriptor.resource.journalDatabase(label),
    ).database
    const probe: ReactiveProbe = {
      scope,
      projection,
      journalDatabase,
      projectionDatabase,
      registry,
      atom,
      write: write as unknown as Atom.Writable<
        AsyncResult.AsyncResult<Bookmark, unknown>,
        unknown
      >,
      atomUpdates,
      unsubscribe,
    }
    reactiveProbes.set(label, probe)
    yield* waitReactiveSuccess(probe).pipe(Effect.orDie)
    return {
      rows: reactiveRows(probe),
      atomUpdates: atomUpdates.count,
      storeId: reactiveStoreId(label),
      journalDatabase,
      projectionDatabase,
    }
  })
  return Effect.runPromise(program)
}

export const reactiveStateProbe = async (label: string) => {
  const probe = requireReactive(label)
  const program = Effect.gen(function* () {
    const status = yield* probe.projection.status
    return {
      rows: reactiveRows(probe),
      atomUpdates: probe.atomUpdates.count,
      tag: reactiveAtomValue(probe)._tag,
      status: status._tag,
      appliedEntries: status._tag === "ready" ? status.appliedEntries : -1,
      journalScans:
        status._tag === "ready" || status._tag === "blocked"
          ? status.journalScans
          : -1,
    }
  })
  return Effect.runPromise(program)
}

export const reactiveMutateProbe = async (
  label: string,
  id: string,
  msecs: number,
) => {
  const probe = requireReactive(label)
  const program = Effect.gen(function* () {
    probe.registry.set(
      probe.write,
      BookmarkRow.set({ characterId: id, createdAt: new Date(msecs) }).payload,
    )
    yield* AtomRegistry.getResult(probe.registry, probe.write, {
      suspendOnWaiting: true,
    }).pipe(Effect.orDie)
    yield* waitReactiveRows(probe, (rows) =>
      rows.some((row) => row.id === id),
    ).pipe(Effect.orDie)
    const status = yield* probe.projection.status
    return {
      rows: reactiveRows(probe),
      atomUpdates: probe.atomUpdates.count,
      appliedEntries: status._tag === "ready" ? status.appliedEntries : -1,
    }
  })
  return Effect.runPromise(program)
}

/** Lifecycle/focus recovery entry point in place of a real visibility event. */
export const reactiveRecheckProbe = async (
  label: string,
  expectedId?: string,
) => {
  const probe = requireReactive(label)
  const program = Effect.gen(function* () {
    yield* probe.projection.recheck
    yield* (
      expectedId === undefined
        ? waitReactiveSuccess(probe)
        : waitReactiveRows(probe, (rows) =>
            rows.some((row) => row.id === expectedId),
          )
    ).pipe(Effect.orDie)
    const status = yield* probe.projection.status
    return {
      rows: reactiveRows(probe),
      atomUpdates: probe.atomUpdates.count,
      appliedEntries: status._tag === "ready" ? status.appliedEntries : -1,
    }
  })
  return Effect.runPromise(program)
}

/**
 * Commit to the journal without materializing or posting: the writer "crashed"
 * between the durable journal commit and the projection transaction.
 */
export const reactiveStageJournalProbe = async (
  label: string,
  id: string,
  msecs: number,
) => {
  const probe = requireReactive(label)
  const program = Effect.gen(function* () {
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      localProjection.journal(probe.journalDatabase),
      scope,
    )
    const journal = Context.get(context, EventJournal.EventJournal)
    const payload = Schema.encodeSync(
      SchemaBinary.toCodec(BookmarkRow.payload),
    )(BookmarkRow.set({ characterId: id, createdAt: new Date(msecs) }).payload)
    yield* journal.writeMany({
      entries: [{ event: BookmarkRow.tag, primaryKey: id, payload }],
      effect: () => Effect.void,
    })
    const entries = (yield* journal.entries).length
    yield* Scope.close(scope, Exit.void)
    return { journalEntries: entries }
  })
  return Effect.runPromise(program)
}

/**
 * Post one valid projection invalidation that yields an unchanged row set, so
 * the receiver reruns its keyed query and equivalent-result equality is the
 * only thing preventing a visible update.
 */
export const reactiveRedundantHintProbe = async (label: string) => {
  const probe = requireReactive(label)
  const value = reactiveAtomValue(probe)
  const ids = value._tag === "Success" ? [...value.value.keys()] : []
  const storeId = String(reactiveStoreId(label))
  const key = `${storeId}:${BookmarkProjectionTable.tableName}`
  const channel = new BroadcastChannel(
    `effect-projection-hints:${probe.projectionDatabase}`,
  )
  channel.postMessage({
    type: "projection",
    storeId,
    keys: { [key]: ids },
    all: [],
  })
  channel.close()
  return { posted: ids.length, key }
}
