import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbVersion,
} from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage } from "effect/eventlog"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import { BookmarkProjectionTable } from "../src/bookmarks/BookmarkProjection.ts"
import {
  eventRowProjection,
  EventRowProjectionConfigError,
} from "../src/replication/EventRowProjection.ts"
import * as Model from "../src/replication/Model.ts"
import {
  makeProjection,
  namespacedTable,
  ProgressTable,
  ProjectionMetaTable,
  ProjectionResetTable,
} from "../src/replication/Projection.ts"
import { makeProjectionDatabase } from "../src/replication/ProjectionDatabase.ts"

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let counter = 0
const uniqueDatabase = (label: string) =>
  `p05-row-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

const Row = Schema.Struct({
  id: Schema.NonEmptyString,
  name: Schema.String,
  updatedAt: Schema.Date,
})
const RowModel = Model.make("TestProjectionRow", {
  version: 1,
  key: Row.fields.id,
  schema: Row,
})
const TestRow = EventRow.make("TestProjectionRow.v1", {
  key: "id",
  schema: RowModel.schema,
})

const TestTable = namespacedTable({
  name: "test-row",
  schema: TestRow.schema,
  key: "id",
})

const TestVersion = IndexedDbVersion.make(
  TestTable.definition,
  ProgressTable,
  ProjectionMetaTable,
  ProjectionResetTable,
)

const TestSchema = IndexedDbDatabase.make(TestVersion, (api) =>
  Effect.gen(function* () {
    yield* api.createObjectStore(TestTable.tableName)
    yield* api.createIndex(TestTable.tableName, "byNamespace")
    yield* api.createObjectStore(ProgressTable.tableName)
    yield* api.createIndex(ProgressTable.tableName, "byNamespace")
    yield* api.createObjectStore(ProjectionMetaTable.tableName)
    yield* api.createObjectStore(ProjectionResetTable.tableName)
  }),
)

const TestDomain = eventRowProjection<typeof TestVersion>()({
  table: TestTable,
  row: TestRow,
  schemaVersion: 1,
  digest: (row) => [row.id, row.name, row.updatedAt.getTime()],
})

const storeId = EventLogMessage.StoreId.make("test-projection:alice")

const encode = Schema.encodeSync(SchemaBinary.toCodec(TestRow.payload))

const write = (
  journal: EventJournal.EventJournal["Service"],
  entry: ReturnType<typeof TestRow.set>,
) =>
  journal.writeMany({
    entries: [
      {
        event: entry.event,
        primaryKey: TestRow.primaryKey(entry.payload),
        payload: encode(entry.payload),
      },
    ],
    effect: () => Effect.void,
  })

const date = (msecs: number) => new Date(msecs)

describe("EventRow projection factory", () => {
  it.live("materializes set, patch, and remove with integrity and keys", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      yield* Effect.scoped(
        Effect.gen(function* () {
          const database = yield* makeProjectionDatabase({
            database: uniqueDatabase("domain"),
            schema: TestSchema,
            indexedDb: fakeIndexedDb,
          })
          const projection = yield* makeProjection(TestDomain, {
            database,
            journalDatabase: uniqueDatabase("journal"),
            storeId,
            journal: () => Layer.succeed(EventJournal.EventJournal, journal),
          })

          yield* write(
            journal,
            TestRow.set({ id: "fox", name: "Fox", updatedAt: date(1) }),
          )
          yield* write(
            journal,
            TestRow.set({ id: "wolf", name: "Wolf", updatedAt: date(2) }),
          )
          yield* projection.reconcile
          const inserted = yield* projection.read
          expect(inserted).toEqual([
            { id: "fox", name: "Fox", updatedAt: date(1) },
            { id: "wolf", name: "Wolf", updatedAt: date(2) },
          ])

          yield* write(journal, TestRow.patch("fox", { name: "Fox II" }))
          yield* projection.reconcile
          const patched = yield* projection.read
          expect(patched).toEqual([
            { id: "fox", name: "Fox II", updatedAt: date(1) },
            { id: "wolf", name: "Wolf", updatedAt: date(2) },
          ])

          // A patch for a missing row is a native no-op, not an upsert.
          yield* write(journal, TestRow.patch("bear", { name: "Bear" }))
          yield* projection.reconcile
          const afterMissingPatch = yield* projection.read
          expect(afterMissingPatch).toHaveLength(2)

          yield* write(journal, TestRow.remove("fox"))
          yield* projection.reconcile
          const removed = yield* projection.read
          expect(removed).toEqual([
            { id: "wolf", name: "Wolf", updatedAt: date(2) },
          ])
        }),
      )
    }),
  )

  const configError = (build: () => unknown) => {
    try {
      build()
    } catch (error) {
      return error
    }
    return undefined
  }

  it("rejects a declared single-field key row", () => {
    const Declared = EventRow.make("DeclaredProjectionRow.v1", {
      key: { fields: ["id"], derive: ({ id }) => id },
      schema: RowModel.schema,
    })
    const DeclaredTable = namespacedTable({
      name: "declared-row",
      schema: Declared.schema,
      key: "id",
    })
    const error = configError(() =>
      eventRowProjection<typeof TestVersion>()({
        table: DeclaredTable,
        row: Declared,
        schemaVersion: 1,
        digest: () => [],
      }),
    )
    expect(error).toBeInstanceOf(EventRowProjectionConfigError)
    expect(error).toMatchObject({ reason: "declared-key" })
  })

  it("rejects a derived/composite key row", () => {
    const Composite = EventRow.make("CompositeProjectionRow.v1", {
      key: {
        fields: ["characterId", "id"],
        derive: ({ characterId, id }) => JSON.stringify([characterId, id]),
      },
      schema: Schema.Struct({
        characterId: Schema.String,
        id: Schema.String,
      }),
    })
    const error = configError(() =>
      eventRowProjection<typeof TestVersion>()({
        // The composite store is intentionally not modeled: the factory refuses
        // the declaration before any native key would be written.
        table: TestTable as never,
        row: Composite as never,
        schemaVersion: 1,
        digest: () => [],
      }),
    )
    expect(error).toBeInstanceOf(EventRowProjectionConfigError)
    expect(error).toMatchObject({ reason: "multiple-fields" })
  })

  it("keeps the bookmark storage identity unchanged", () => {
    expect(BookmarkProjectionTable.tableName).toBe("bookmark-resource")
    expect(BookmarkProjectionTable.definition.keyPath).toEqual([
      "namespace",
      "characterId",
    ])
    expect(BookmarkProjectionTable.definition.indexes).toEqual({
      byNamespace: "namespace",
    })
  })
})
