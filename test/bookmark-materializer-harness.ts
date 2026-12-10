import { IndexedDb, type IndexedDbQueryBuilder } from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage, EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Ref from "effect/Ref"
import * as Schema from "effect/Schema"
import * as Semaphore from "effect/Semaphore"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  AppProjectionSchema as AccountProjectionSchema,
  AppProjectionVersion as AccountProjectionVersion,
} from "../src/app/AppDatabase.ts"
import {
  BookmarkProjection,
  BookmarkProjectionTable,
  BookmarkProjectionVersion,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import {
  BookmarkRow,
  BookmarkStore,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import {
  makeAccountProjection,
  makeProjectionDatabase,
  type AccountProjection,
} from "../src/replication/browser/AccountProjection.ts"
import { conflictsFor } from "../src/replication/JournalReplay.ts"
import {
  makeProjectionMaterializer,
  type ProjectionBindingError,
  type ProjectionDomain,
  type ProjectionMaterializer,
} from "../src/replication/projection/ProjectionMaterializer.ts"
import {
  ProjectionControls,
  ProjectionMetaTable,
  ProjectionProgressTable,
  type ProjectionMetaRow,
  type ProjectionProgressRow,
} from "../src/replication/projection/ProjectionSchema.ts"

export const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let counter = 0
export const uniqueDatabase = (label: string) =>
  `bounded-a4-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

export const installJournalGlobals = () => {
  Object.assign(globalThis, { indexedDB, IDBKeyRange })
}

export const makeOwner = (
  database: string,
): Effect.Effect<
  AccountProjection<typeof AccountProjectionVersion>,
  never,
  import("effect/Scope").Scope
> =>
  makeAccountProjection({
    database,
    schema: AccountProjectionSchema,
    indexedDb: fakeIndexedDb,
  })

/**
 * Test-only low-level adapter. Production no longer owns a bookmark
 * materializer factory: the ordinary persistent replica builds it from the
 * settled `BookmarkProjection` declaration.
 */
export const bookmarkMaterializer = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof AccountProjectionVersion>
  readonly journal: EventJournal.EventJournal["Service"]
  /** Override the domain to gate or fail preparation in a test. */
  readonly domain?: ProjectionDomain<
    typeof BookmarkProjectionVersion,
    BookmarkProjectionRow
  >
}): Effect.Effect<
  ProjectionMaterializer<BookmarkProjectionRow>,
  ProjectionBindingError
> =>
  makeProjectionMaterializer({
    owner: {
      use: (f) =>
        makeProjectionDatabase(options.owner).use(BookmarkProjectionVersion)(f),
    },
    journal: options.journal,
    storeId: BookmarkStore.make(options.account),
    binding: { parse: BookmarkStore.parse, resourceKey: options.account },
    controls: ProjectionControls,
    domain: options.domain ?? BookmarkProjection,
  })

export const makeJournal = (
  database: string,
): Effect.Effect<
  EventJournal.EventJournal["Service"],
  never,
  import("effect/Scope").Scope
> => EventJournal.makeIndexedDb({ database }).pipe(Effect.orDie)

/** Emulate the journal's per-instance semaphore fallback when Web Locks exist. */
export const withFallbackLock = (
  journal: EventJournal.EventJournal["Service"],
): Effect.Effect<EventJournal.EventJournal["Service"]> =>
  Effect.map(Semaphore.make(1), (semaphore) => ({
    ...journal,
    withLock: () => (effect) => semaphore.withPermit(effect),
  }))

export const bookmark = (characterId: string, msecs = 0): Bookmark => ({
  characterId,
  createdAt: new Date(msecs),
})

const encode = (payload: Schema.Schema.Type<typeof BookmarkRow.payload>) =>
  Schema.encodeSync(SchemaBinary.toCodec(BookmarkRow.payload))(payload)

type BookmarkWrite = {
  readonly event: string
  readonly payload: Schema.Schema.Type<typeof BookmarkRow.payload>
}

const encoded = (write: BookmarkWrite) => ({
  event: write.event,
  primaryKey: BookmarkRow.primaryKey(write.payload),
  payload: encode(write.payload),
})

export const writeLocal = (
  journal: EventJournal.EventJournal["Service"],
  [first, ...rest]: [BookmarkWrite, ...Array<BookmarkWrite>],
) =>
  journal.writeMany({
    entries: [encoded(first), ...rest.map(encoded)],
    effect: () => Effect.void,
  })

export const importRemote = (
  journal: EventJournal.EventJournal["Service"],
  remoteId: EventJournal.RemoteId,
  entries: ReadonlyArray<EventJournal.RemoteEntry>,
) =>
  journal.writeFromRemote({
    remoteId,
    entries,
    effect: () => Effect.void,
  })

export const remoteEntry = (
  msecs: number,
  remoteSequence: number,
  write: BookmarkWrite,
) =>
  new EventJournal.RemoteEntry({
    remoteSequence,
    entry: new EventJournal.Entry({
      id: EventJournal.makeEntryIdUnsafe({ msecs }),
      event: write.event,
      primaryKey: BookmarkRow.primaryKey(write.payload),
      payload: encode(write.payload),
    }),
  })

type QueryBuilder = IndexedDbQueryBuilder.IndexedDbQueryBuilder<
  typeof AccountProjectionVersion
>

/** Inspect the durable projection directly, outside any materializer health gate. */
export const withSchema = <A>(
  database: string,
  f: (
    qb: QueryBuilder,
  ) => Effect.Effect<A, IndexedDbQueryBuilder.IndexedDbQueryError>,
): Effect.Effect<A> =>
  Effect.gen(function* () {
    const qb = yield* AccountProjectionSchema.getQueryBuilder
    return yield* f(qb)
  }).pipe(
    Effect.provide(
      AccountProjectionSchema.layer(database).pipe(
        Layer.provide(fakeIndexedDb),
      ),
    ),
    Effect.catchTag("IndexedDbDatabaseError", (error) => Effect.die(error)),
    Effect.orDie,
  )

export const inspectRows = (database: string, namespace: string) =>
  withSchema(database, (qb) =>
    qb
      .from(BookmarkProjectionTable.tableName)
      .select("byNamespace")
      .equals(namespace),
  )

export const inspectProgress = (database: string, namespace: string) =>
  withSchema(database, (qb) =>
    qb
      .from(ProjectionProgressTable.tableName)
      .select("byNamespace")
      .equals(namespace),
  )

export const inspectMeta = (
  database: string,
  namespace: string,
): Effect.Effect<ProjectionMetaRow | undefined> =>
  withSchema(database, (qb) =>
    qb
      .from(ProjectionMetaTable.tableName)
      .select()
      .equals(namespace)
      .pipe(Effect.map((rows) => rows[0])),
  )

export const seedSibling = (
  database: string,
  namespace: string,
): Effect.Effect<void> =>
  withSchema(database, (qb) =>
    Effect.gen(function* () {
      yield* qb.from(BookmarkProjectionTable.tableName).upsert({
        namespace,
        characterId: "sibling",
        createdAt: new Date(7),
      })
      yield* qb
        .from(ProjectionProgressTable.tableName)
        .upsert({ namespace, entryId: "sibling-entry" })
      yield* qb.from(ProjectionMetaTable.tableName).upsert({
        namespace,
        schemaVersion: 1,
        revision: 7,
      })
    }),
  )

export const setMeta = (
  database: string,
  row: ProjectionMetaRow,
): Effect.Effect<void> =>
  withSchema(database, (qb) =>
    qb.from(ProjectionMetaTable.tableName).upsert(row).pipe(Effect.asVoid),
  )

export const deleteMeta = (
  database: string,
  namespace: string,
): Effect.Effect<void> =>
  withSchema(database, (qb) =>
    qb
      .from(ProjectionMetaTable.tableName)
      .delete()
      .equals(namespace)
      .pipe(Effect.asVoid),
  )

export const insertProgress = (
  database: string,
  row: ProjectionProgressRow,
): Effect.Effect<void> =>
  withSchema(database, (qb) =>
    qb.from(ProjectionProgressTable.tableName).upsert(row).pipe(Effect.asVoid),
  )

export const setRow = (
  database: string,
  row: BookmarkProjectionRow,
): Effect.Effect<void> =>
  withSchema(database, (qb) =>
    qb.from(BookmarkProjectionTable.tableName).upsert(row).pipe(Effect.asVoid),
  )

const decode = (payload: Uint8Array) =>
  Schema.decodeUnknownEffect(SchemaBinary.toCodec(BookmarkRow.payload))(payload)

/**
 * Independent in-memory cold replay using the native EventRow handler. It is an
 * oracle for the materializer, not a shared prepare implementation.
 */
export const coldReplay = (
  journal: EventJournal.EventJournal["Service"],
  storeId: EventLogMessage.StoreId,
): Effect.Effect<ReadonlyMap<string, Bookmark>> =>
  Effect.gen(function* () {
    const rows = yield* Ref.make<ReadonlyMap<string, Bookmark>>(new Map())
    const handler = EventRow.handler(BookmarkRow, {
      set: (row) =>
        Ref.update(rows, (current) =>
          new Map(current).set(row.characterId, row),
        ),
      patch: (key, fields) =>
        Ref.update(rows, (current) => {
          const row = current.get(key)
          if (row === undefined) return current
          return new Map(current).set(key, { ...row, ...fields })
        }),
      remove: (key) =>
        Ref.update(rows, (current) => {
          if (!current.has(key)) return current
          const next = new Map(current)
          next.delete(key)
          return next
        }),
    })
    const entries = [...(yield* journal.entries)].sort((a, b) =>
      EventJournal.EntryIdOrder(a.id, b.id),
    )
    yield* Effect.forEach(
      entries,
      (entry) =>
        Effect.gen(function* () {
          const payload = yield* decode(entry.payload)
          const conflicts = yield* Effect.forEach(
            conflictsFor(entries, entry),
            (conflict) =>
              Effect.map(decode(conflict.payload), (payload) => ({
                entry: conflict,
                payload,
              })),
          )
          yield* handler({
            storeId,
            entry,
            payload,
            conflicts,
          })
        }),
      { discard: true },
    )
    return yield* Ref.get(rows)
  }).pipe(Effect.orDie)
