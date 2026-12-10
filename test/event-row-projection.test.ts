import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
  type IndexedDbQueryBuilder,
} from "@effect/platform-browser"
import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage } from "effect/eventlog"
import { EventRow } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as SchemaGetter from "effect/SchemaGetter"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  BookmarkProjectionTable,
  BookmarkProjectionVersion,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow } from "../src/bookmarks/Bookmarks.ts"
import {
  PreferenceProjectionTable,
  PreferenceProjectionVersion,
  type PreferenceProjectionRow,
} from "../src/preferences/PreferenceProjection.ts"
import { UserPreferenceAssignment } from "../src/preferences/Preferences.ts"
import { conflictsFor } from "../src/replication/JournalReplay.ts"
import {
  ProjectionConfigError,
  type ProjectionDomain,
} from "../src/replication/projection/Projection.ts"
import * as Projection from "../src/replication/projection/Projection.ts"
import {
  type ProjectionDomain as BoundedProjectionDomain,
  ProjectionError,
  type ProjectionRowChange,
} from "../src/replication/projection/ProjectionMaterializer.ts"
import { ProjectionProgressTable } from "../src/replication/projection/ProjectionSchema.ts"

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let counter = 0
const uniqueDatabase = (label: string) =>
  `event-row-projection-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

beforeAll(() => {
  Object.assign(globalThis, { indexedDB, IDBKeyRange })
})

const FixtureRow = EventRow.make("FixtureRow.v1", {
  key: "id",
  schema: Schema.Struct({
    id: Schema.NonEmptyString,
    name: Schema.String,
    count: Schema.Int,
  }),
})

const FixtureTable = IndexedDbTable.make({
  name: "fixture-resource",
  schema: Schema.Struct({
    namespace: Schema.String,
    ...FixtureRow.schema.fields,
  }),
  keyPath: ["namespace", "id"],
  indexes: { byNamespace: "namespace" },
})

const SettingRow = EventRow.make("FixtureSetting.v1", {
  key: "setting",
  schema: Schema.Struct({
    setting: Schema.Literals(["mature", "blur"]),
    value: Schema.Boolean,
  }),
})

const SettingTable = IndexedDbTable.make({
  name: "fixture-setting",
  schema: Schema.Struct({
    namespace: Schema.String,
    ...SettingRow.schema.fields,
  }),
  keyPath: ["namespace", "setting"],
  indexes: { byNamespace: "namespace" },
})

const FixtureVersion = IndexedDbVersion.make(FixtureTable, SettingTable)

const FixtureSchema = IndexedDbDatabase.make(FixtureVersion, (api) =>
  Effect.gen(function* () {
    yield* api.createObjectStore(FixtureTable.tableName)
    yield* api.createIndex(FixtureTable.tableName, "byNamespace")
    yield* api.createObjectStore(SettingTable.tableName)
    yield* api.createIndex(SettingTable.tableName, "byNamespace")
  }),
)

const FixtureProjection = Projection.eventRow(FixtureRow, {
  version: FixtureVersion,
  table: FixtureTable,
  schemaVersion: 3,
})

const SettingProjection = Projection.eventRow(SettingRow, {
  version: FixtureVersion,
  table: SettingTable,
  schemaVersion: 2,
})

type FixtureBuilder = IndexedDbQueryBuilder.IndexedDbQueryBuilder<
  typeof FixtureVersion
>

const withFixture = <A, E>(
  database: string,
  f: (qb: FixtureBuilder) => Effect.Effect<A, E>,
): Effect.Effect<A> =>
  Effect.gen(function* () {
    const qb = yield* FixtureSchema.getQueryBuilder
    return yield* f(qb)
  }).pipe(
    Effect.provide(
      FixtureSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
    ),
    Effect.orDie,
  )

const fixtureStoreId = EventLogMessage.StoreId.make("fixture:alice")
const fixtureNamespace = String(fixtureStoreId)
const otherStoreId = EventLogMessage.StoreId.make("fixture:bob")
const otherNamespace = String(otherStoreId)

const encodeFixture = Schema.encodeSync(
  SchemaBinary.toCodec(FixtureRow.payload),
)
const encodeSetting = Schema.encodeSync(
  SchemaBinary.toCodec(SettingRow.payload),
)

const fixtureEntry = (
  msecs: number,
  write: ReturnType<typeof FixtureRow.set>,
) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe({ msecs }),
    event: write.event,
    primaryKey: FixtureRow.primaryKey(write.payload),
    payload: encodeFixture(write.payload),
  })

const settingEntry = (
  msecs: number,
  write: ReturnType<typeof SettingRow.set>,
) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe({ msecs }),
    event: write.event,
    primaryKey: SettingRow.primaryKey(write.payload),
    payload: encodeSetting(write.payload),
  })

const malformedEntry = (msecs: number, primaryKey = "fox") =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe({ msecs }),
    event: FixtureRow.tag,
    primaryKey,
    payload: new Uint8Array([0, 0, 0]),
  })

const typedFailure = <A, E>(exit: Exit.Exit<A, E>): E => {
  if (Exit.isSuccess(exit)) throw new Error("expected a failure")
  const failure = Cause.findErrorOption(exit.cause)
  if (failure._tag === "None") throw new Error("expected a typed failure")
  return failure.value
}

/**
 * Apply entries with the bounded materializer's staging rules: set replaces,
 * patch reads the current row and never creates one, remove deletes. Conflict
 * resolution stays in the native EventRow handler inside `domain.prepare`.
 */
const replay = <Row>(
  domain: ProjectionDomain<typeof FixtureVersion, Row>,
  database: string,
  entries: ReadonlyArray<EventJournal.Entry>,
  storeId = fixtureStoreId,
): Effect.Effect<ReadonlyArray<ProjectionRowChange<Row>>, ProjectionError> =>
  Effect.gen(function* () {
    const namespace = String(storeId)
    const ordered = [...entries].sort((a, b) =>
      EventJournal.EntryIdOrder(a.id, b.id),
    )
    const staged = new Map<string, Row | undefined>()
    const currentRow = (key: string): Effect.Effect<Row | undefined> =>
      staged.has(key)
        ? Effect.succeed(staged.get(key))
        : withFixture(database, (qb) => domain.readRow(qb, namespace, key))
    for (const entry of ordered) {
      if (!domain.isRelevant(entry)) continue
      const ops = yield* domain.prepare({
        storeId,
        entry,
        conflicts: conflictsFor(ordered, entry),
      })
      for (const op of ops) {
        switch (op._tag) {
          case "set":
            staged.set(domain.keyOf(op.row), op.row)
            break
          case "remove":
            staged.set(op.key, undefined)
            break
          case "patch": {
            const current = yield* currentRow(op.key)
            staged.set(
              op.key,
              current === undefined ? undefined : { ...current, ...op.fields },
            )
            break
          }
          case "modify": {
            const current = yield* currentRow(op.key)
            staged.set(op.key, op.reduce(current))
            break
          }
        }
      }
    }
    const changes: Array<ProjectionRowChange<Row>> = Array.from(
      staged,
      ([key, row]) =>
        row === undefined
          ? ({ _tag: "delete", key } as const)
          : ({ _tag: "upsert", row } as const),
    )
    if (changes.length > 0)
      yield* withFixture(database, (qb) =>
        qb.withTransaction({ tables: [domain.table], mode: "readwrite" })(
          domain.writeRows(qb, namespace, changes),
        ),
      )
    return changes
  })

const readFixture = (database: string, storeId = fixtureStoreId) =>
  withFixture(database, (qb) => FixtureProjection.readRows(qb, String(storeId)))

describe("Projection.eventRow", () => {
  it.live("uses the explicit table contract and schema version", () =>
    Effect.sync(() => {
      expect(FixtureProjection.table).toBe("fixture-resource")
      expect(FixtureProjection.schemaVersion).toBe(3)
      expect(
        FixtureProjection.keyOf({
          namespace: fixtureNamespace,
          id: "fox",
          name: "Fox",
          count: 1,
        }),
      ).toBe("fox")
    }),
  )

  it.live(
    "materializes set, patch, and remove; a missing patch is a no-op",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("rows")
        const entries = [
          fixtureEntry(
            100,
            FixtureRow.set({ id: "fox", name: "Fox", count: 1 }),
          ),
          fixtureEntry(
            200,
            FixtureRow.patch("fox", { name: "Fox II", count: 2 }),
          ),
          fixtureEntry(
            150,
            FixtureRow.patch("bear", { name: "Bear", count: 9 }),
          ),
          fixtureEntry(
            100,
            FixtureRow.set({ id: "wolf", name: "Wolf", count: 3 }),
          ),
        ]
        yield* replay(FixtureProjection, database, entries)
        expect(yield* readFixture(database)).toEqual([
          {
            namespace: fixtureNamespace,
            id: "fox",
            name: "Fox II",
            count: 2,
          },
          {
            namespace: fixtureNamespace,
            id: "wolf",
            name: "Wolf",
            count: 3,
          },
        ])

        yield* replay(FixtureProjection, database, [
          ...entries,
          fixtureEntry(300, FixtureRow.remove("fox")),
        ])
        expect(yield* readFixture(database)).toEqual([
          {
            namespace: fixtureNamespace,
            id: "wolf",
            name: "Wolf",
            count: 3,
          },
        ])
      }),
  )

  it.live("resolves late older sets and patches with native LWW", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("late")
      yield* replay(FixtureProjection, database, [
        fixtureEntry(
          100,
          FixtureRow.set({ id: "fox", name: "Base", count: 1 }),
        ),
        fixtureEntry(300, FixtureRow.patch("fox", { name: "Newer" })),
        fixtureEntry(
          200,
          FixtureRow.set({ id: "fox", name: "Older", count: 9 }),
        ),
      ])
      expect(yield* readFixture(database)).toEqual([
        {
          namespace: fixtureNamespace,
          id: "fox",
          name: "Newer",
          count: 9,
        },
      ])

      yield* replay(FixtureProjection, database, [
        fixtureEntry(
          100,
          FixtureRow.set({ id: "fox", name: "Base", count: 1 }),
        ),
        fixtureEntry(250, FixtureRow.patch("fox", { name: "Resurrect" })),
        fixtureEntry(400, FixtureRow.remove("fox")),
      ])
      expect(yield* readFixture(database)).toEqual([])
    }),
  )

  it.live("keeps malformed entry and conflict payloads typed", () =>
    Effect.gen(function* () {
      const entryFailure = yield* FixtureProjection.prepare({
        storeId: fixtureStoreId,
        entry: malformedEntry(100),
        conflicts: [],
      }).pipe(Effect.exit)
      expect(typedFailure(entryFailure)).toMatchObject({
        _tag: "ProjectionError",
        operation: "prepare",
      })

      const valid = fixtureEntry(
        100,
        FixtureRow.set({ id: "fox", name: "Fox", count: 1 }),
      )
      const conflictFailure = yield* FixtureProjection.prepare({
        storeId: fixtureStoreId,
        entry: valid,
        conflicts: [malformedEntry(200)],
      }).pipe(Effect.exit)
      expect(typedFailure(conflictFailure)).toBeInstanceOf(ProjectionError)
    }),
  )

  it.live("isolates namespaces for reads, writes, and clears", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("namespaces")
      yield* replay(FixtureProjection, database, [
        fixtureEntry(
          100,
          FixtureRow.set({ id: "fox", name: "Alice", count: 1 }),
        ),
      ])
      yield* replay(
        FixtureProjection,
        database,
        [
          fixtureEntry(
            100,
            FixtureRow.set({ id: "fox", name: "Bob", count: 2 }),
          ),
        ],
        otherStoreId,
      )
      expect(yield* readFixture(database)).toHaveLength(1)
      expect(yield* readFixture(database, otherStoreId)).toHaveLength(1)

      yield* withFixture(database, (qb) =>
        FixtureProjection.clearRows(qb, fixtureNamespace),
      )
      expect(yield* readFixture(database)).toEqual([])
      expect(yield* readFixture(database, otherStoreId)).toEqual([
        {
          namespace: otherNamespace,
          id: "fox",
          name: "Bob",
          count: 2,
        },
      ])
    }),
  )

  it.live(
    "treats an unparseable literal key as absent and a delete no-op",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("keys")
        yield* replay(SettingProjection, database, [
          settingEntry(100, SettingRow.set({ setting: "mature", value: true })),
        ])
        expect(
          yield* withFixture(database, (qb) =>
            SettingProjection.readRow(qb, fixtureNamespace, "nope"),
          ),
        ).toBeUndefined()
        yield* withFixture(database, (qb) =>
          SettingProjection.writeRows(qb, fixtureNamespace, [
            { _tag: "delete", key: "nope" },
          ]),
        )
        expect(
          yield* withFixture(database, (qb) =>
            SettingProjection.readRows(qb, fixtureNamespace),
          ),
        ).toEqual([
          { namespace: fixtureNamespace, setting: "mature", value: true },
        ])
      }),
  )
})

describe("Projection configuration", () => {
  it("rejects a declared or composite key", () => {
    const Declared = EventRow.make("DeclaredRow.v1", {
      key: { fields: ["id"], derive: ({ id }) => id },
      schema: FixtureRow.schema,
    })
    expect(() =>
      Projection.eventRow(Declared, {
        version: FixtureVersion,
        table: FixtureTable,
        schemaVersion: 1,
      }),
    ).toThrow(ProjectionConfigError)

    const Composite = EventRow.make("CompositeRow.v1", {
      key: {
        fields: ["id", "name"],
        derive: ({ id, name }) => `${id}:${name}`,
      },
      schema: FixtureRow.schema,
    })
    expect(() =>
      Projection.eventRow(Composite, {
        version: FixtureVersion,
        table: FixtureTable,
        schemaVersion: 1,
      }),
    ).toThrow(ProjectionConfigError)
  })

  it("rejects a non-string key", () => {
    const NumberKey = EventRow.make("NumberKeyRow.v1", {
      key: "count",
      schema: FixtureRow.schema,
    })
    expect(() =>
      Projection.eventRow(NumberKey, {
        version: FixtureVersion,
        table: FixtureTable,
        schemaVersion: 1,
      }),
    ).toThrow(ProjectionConfigError)
  })

  it("rejects a row that declares the reserved namespace field", () => {
    const NamespacedRow = EventRow.make("NamespacedRow.v1", {
      key: "id",
      schema: Schema.Struct({
        id: Schema.String,
        namespace: Schema.String,
      }),
    })
    const build = () =>
      // @ts-expect-error - namespace is reserved storage metadata
      Projection.eventRow(NamespacedRow, {
        version: FixtureVersion,
        table: FixtureTable,
        schemaVersion: 1,
      })
    expect(build).toThrow(ProjectionConfigError)
  })

  it("rejects a same-name table the version does not declare", () => {
    // Identical shape, different value: only the version's own table may be
    // queried and written, so a lookalike cannot disagree with native storage.
    const Duplicate = IndexedDbTable.make({
      name: FixtureTable.tableName,
      schema: Schema.Struct({
        namespace: Schema.String,
        ...FixtureRow.schema.fields,
      }),
      keyPath: ["namespace", "id"],
      indexes: { byNamespace: "namespace" },
    })
    const build = () =>
      Projection.eventRow(FixtureRow, {
        version: FixtureVersion,
        table: Duplicate,
        schemaVersion: 1,
      })
    expect(build).toThrow(ProjectionConfigError)
    expect(build).toThrow(/is not the table its native version declares/)
  })

  it("rejects a shared control table as a resource table", () => {
    const ControlVersion = IndexedDbVersion.make(
      ProjectionProgressTable,
      FixtureTable,
    )
    const build = () =>
      Projection.make({
        version: ControlVersion,
        // @ts-expect-error - control tables are not resource tables
        table: ProjectionProgressTable,
        schemaVersion: 1,
        isRelevant: () => true,
        keyOf: (row) => row.namespace,
        prepare: () => Effect.succeed([]),
      })
    expect(build).toThrow(ProjectionConfigError)
  })

  it("rejects an encoded literal key", () => {
    // A transformed literal stores its decoded value but `parseKey` would have
    // to decode that stored value again. Reject it like an encoded string.
    const TransformedLiteral = Schema.Literal("stored").pipe(
      Schema.decodeTo(Schema.Literal("decoded"), {
        decode: SchemaGetter.transform(() => "decoded" as const),
        encode: SchemaGetter.transform(() => "stored" as const),
      }),
    )
    const EncodedRow = EventRow.make("EncodedLiteralRow.v1", {
      key: "id",
      schema: Schema.Struct({ id: TransformedLiteral, name: Schema.String }),
    })
    const EncodedTable = IndexedDbTable.make({
      name: "encoded-literal-resource",
      schema: Schema.Struct({
        namespace: Schema.String,
        id: Schema.Literal("decoded"),
        name: Schema.String,
      }),
      keyPath: ["namespace", "id"],
      indexes: { byNamespace: "namespace" },
    })
    expect(() =>
      Projection.eventRow(EncodedRow, {
        version: IndexedDbVersion.make(EncodedTable),
        table: EncodedTable,
        schemaVersion: 1,
      }),
    ).toThrow(ProjectionConfigError)
  })

  it("rejects a numeric physical key", () => {
    // Storage writes the decoded value and read/delete look it up as a string,
    // so a numeric key would silently miss even though the row is typed.
    const NumericTable = IndexedDbTable.make({
      name: "numeric-resource",
      schema: Schema.Struct({
        namespace: Schema.String,
        id: Schema.Int,
        name: Schema.String,
      }),
      keyPath: ["namespace", "id"],
      indexes: { byNamespace: "namespace" },
    })
    expect(() =>
      Projection.make({
        version: IndexedDbVersion.make(NumericTable),
        table: NumericTable,
        schemaVersion: 1,
        isRelevant: () => true,
        keyOf: (row) => String(row.id),
        prepare: () => Effect.succeed([]),
      }),
    ).toThrow(/identity-encoded string/)
  })

  it("rejects an encoded namespace", () => {
    const EncodedNamespace = Schema.String.pipe(
      Schema.decodeTo(Schema.String, {
        decode: SchemaGetter.transform((value: string) => value),
        encode: SchemaGetter.transform((value: string) => `account:${value}`),
      }),
    )
    const EncodedNamespaceTable = IndexedDbTable.make({
      name: "encoded-namespace-resource",
      schema: Schema.Struct({
        namespace: EncodedNamespace,
        id: Schema.String,
        name: Schema.String,
      }),
      keyPath: ["namespace", "id"],
      indexes: { byNamespace: "namespace" },
    })
    expect(() =>
      Projection.make({
        version: IndexedDbVersion.make(EncodedNamespaceTable),
        table: EncodedNamespaceTable,
        schemaVersion: 1,
        isRelevant: () => true,
        keyOf: (row) => row.id,
        prepare: () => Effect.succeed([]),
      }),
    ).toThrow(/identity-encoded string/)
  })

  it("rejects an encoded physical key for a plain EventRow key", () => {
    const EncodedKey = Schema.String.pipe(
      Schema.decodeTo(Schema.String, {
        decode: SchemaGetter.transform((value: string) => value),
        encode: SchemaGetter.transform((value: string) => value.toUpperCase()),
      }),
    )
    const PlainRow = EventRow.make("PlainKeyRow.v1", {
      key: "id",
      schema: Schema.Struct({ id: Schema.String, name: Schema.String }),
    })
    const EncodedKeyTable = IndexedDbTable.make({
      name: "encoded-key-resource",
      schema: Schema.Struct({
        namespace: Schema.String,
        id: EncodedKey,
        name: Schema.String,
      }),
      keyPath: ["namespace", "id"],
      indexes: { byNamespace: "namespace" },
    })
    expect(() =>
      Projection.eventRow(PlainRow, {
        version: IndexedDbVersion.make(EncodedKeyTable),
        table: EncodedKeyTable,
        schemaVersion: 1,
      }),
    ).toThrow(/identity-encoded string/)
  })

  it("rejects an encoded union EventRow key", () => {
    // The union node carries its own encoding even when every member is a plain
    // string literal, so the gate must reject at every node.
    const EncodedUnion = Schema.Literals(["a", "b"]).pipe(
      Schema.decodeTo(Schema.Literals(["a", "b"]), {
        decode: SchemaGetter.transform((value: "a" | "b") => value),
        encode: SchemaGetter.transform((value: "a" | "b") => value),
      }),
    )
    const UnionRow = EventRow.make("UnionKeyRow.v1", {
      key: "id",
      schema: Schema.Struct({ id: EncodedUnion }),
    })
    const UnionTable = IndexedDbTable.make({
      name: "encoded-union-resource",
      schema: Schema.Struct({
        namespace: Schema.String,
        id: Schema.Literals(["a", "b"]),
      }),
      keyPath: ["namespace", "id"],
      indexes: { byNamespace: "namespace" },
    })
    expect(() =>
      Projection.eventRow(UnionRow, {
        version: IndexedDbVersion.make(UnionTable),
        table: UnionTable,
        schemaVersion: 1,
      }),
    ).toThrow(/identity-encoded string/)
  })

  it("rejects a table without the namespaced key path or index", () => {
    const WrongKey = IndexedDbTable.make({
      name: "fixture-resource",
      schema: Schema.Struct({
        namespace: Schema.String,
        ...FixtureRow.schema.fields,
      }),
      keyPath: "namespace",
    })
    expect(() =>
      Projection.eventRow(FixtureRow, {
        version: IndexedDbVersion.make(WrongKey),
        // @ts-expect-error - the factory requires ["namespace", key]
        table: WrongKey,
        schemaVersion: 1,
      }),
    ).toThrow(ProjectionConfigError)

    const NoIndex = IndexedDbTable.make({
      name: "fixture-resource",
      schema: Schema.Struct({
        namespace: Schema.String,
        ...FixtureRow.schema.fields,
      }),
      keyPath: ["namespace", "id"],
    })
    expect(() =>
      Projection.eventRow(FixtureRow, {
        version: IndexedDbVersion.make(NoIndex),
        // @ts-expect-error - the factory requires a byNamespace index
        table: NoIndex,
        schemaVersion: 1,
      }),
    ).toThrow(ProjectionConfigError)

    const NoNamespace = IndexedDbTable.make({
      name: "fixture-resource",
      schema: Schema.Struct({ ...FixtureRow.schema.fields }),
      keyPath: "id",
    })
    expect(() =>
      Projection.eventRow(FixtureRow, {
        version: IndexedDbVersion.make(NoNamespace),
        // @ts-expect-error - the factory requires the namespace field
        table: NoNamespace,
        schemaVersion: 1,
      }),
    ).toThrow(ProjectionConfigError)

    const ExtraField = IndexedDbTable.make({
      name: "fixture-resource",
      schema: Schema.Struct({
        namespace: Schema.String,
        ...FixtureRow.schema.fields,
        extra: Schema.String,
      }),
      keyPath: ["namespace", "id"],
      indexes: { byNamespace: "namespace" },
    })
    expect(() =>
      Projection.eventRow(FixtureRow, {
        version: IndexedDbVersion.make(ExtraField),
        // @ts-expect-error - the table row must match the EventRow row
        table: ExtraField,
        schemaVersion: 1,
      }),
    ).toThrow(ProjectionConfigError)
  })
})

describe("Projection.make", () => {
  it.live("owns namespaced storage for a specialized prepare", () =>
    Effect.gen(function* () {
      const Custom = Projection.make({
        version: FixtureVersion,
        table: FixtureTable,
        schemaVersion: 4,
        isRelevant: FixtureProjection.isRelevant,
        keyOf: (row) => row.id,
        prepare: (options) =>
          Effect.map(FixtureProjection.prepare(options), (ops) =>
            ops.map((op) =>
              op._tag === "set"
                ? {
                    ...op,
                    row: { ...op.row, name: op.row.name.toUpperCase() },
                  }
                : op,
            ),
          ),
      })
      const database = uniqueDatabase("custom")
      yield* replay(Custom, database, [
        fixtureEntry(100, FixtureRow.set({ id: "fox", name: "Fox", count: 1 })),
      ])
      expect(
        yield* withFixture(database, (qb) =>
          Custom.readRows(qb, fixtureNamespace),
        ),
      ).toEqual([
        {
          namespace: fixtureNamespace,
          id: "fox",
          name: "FOX",
          count: 1,
        },
      ])
    }),
  )

  it("rejects a same-name table the version does not declare", () => {
    const Duplicate = IndexedDbTable.make({
      name: FixtureTable.tableName,
      schema: Schema.Struct({
        namespace: Schema.String,
        ...FixtureRow.schema.fields,
      }),
      keyPath: ["namespace", "id"],
      indexes: { byNamespace: "namespace" },
    })
    const build = () =>
      Projection.make({
        version: FixtureVersion,
        table: Duplicate,
        schemaVersion: 1,
        isRelevant: () => true,
        keyOf: (row) => row.id,
        prepare: () => Effect.succeed([]),
      })
    expect(build).toThrow(ProjectionConfigError)
  })

  it("derives the row from the native table, not from a caller type", () => {
    type FixtureNativeRow = Schema.Schema.Type<typeof FixtureTable.tableSchema>
    const Custom = Projection.make({
      version: FixtureVersion,
      table: FixtureTable,
      schemaVersion: 1,
      isRelevant: () => true,
      keyOf: (row) => row.id,
      prepare: () => Effect.succeed([]),
    })
    const exact: ProjectionDomain<typeof FixtureVersion, FixtureNativeRow> =
      Custom
    const typeCheck = () => {
      // @ts-expect-error - keyOf is the table's exact row; extra fields are not accepted
      Custom.keyOf({ namespace: "n", id: "i", name: "n", count: 1, extra: "x" })
      Projection.make({
        version: FixtureVersion,
        table: FixtureTable,
        schemaVersion: 1,
        isRelevant: () => true,
        // @ts-expect-error - keyOf receives the native row, so it cannot require more
        keyOf: (row: FixtureNativeRow & { readonly extra: string }) => row.id,
        prepare: () => Effect.succeed([]),
      })
      return exact
    }
    expect(typeCheck).toBeTypeOf("function")
  })
})

describe("ordinary verticals", () => {
  it("keeps the bookmark and preference table contracts without adapter edits", () => {
    const Bookmark = Projection.eventRow(BookmarkRow, {
      version: BookmarkProjectionVersion,
      table: BookmarkProjectionTable,
      schemaVersion: 1,
    })
    const Preference = Projection.eventRow(UserPreferenceAssignment, {
      version: PreferenceProjectionVersion,
      table: PreferenceProjectionTable,
      schemaVersion: 1,
    })
    // The generated domains satisfy the existing bounded materializer contract.
    const _bookmark: BoundedProjectionDomain<
      typeof BookmarkProjectionVersion,
      BookmarkProjectionRow
    > = Bookmark
    const _preference: BoundedProjectionDomain<
      typeof PreferenceProjectionVersion,
      PreferenceProjectionRow
    > = Preference

    expect(_bookmark.table).toBe("bookmark-resource")
    expect(_bookmark.schemaVersion).toBe(1)
    expect(_preference.table).toBe("preference-resource")
    expect(_preference.schemaVersion).toBe(1)
  })

  it.live("prepares bookmark and preference rows with their exact shape", () =>
    Effect.gen(function* () {
      const Bookmark = Projection.eventRow(BookmarkRow, {
        version: BookmarkProjectionVersion,
        table: BookmarkProjectionTable,
        schemaVersion: 1,
      })
      const Preference = Projection.eventRow(UserPreferenceAssignment, {
        version: PreferenceProjectionVersion,
        table: PreferenceProjectionTable,
        schemaVersion: 1,
      })
      const bookmarkEntry = new EventJournal.Entry({
        id: EventJournal.makeEntryIdUnsafe({ msecs: 100 }),
        event: BookmarkRow.tag,
        primaryKey: BookmarkRow.primaryKey(
          BookmarkRow.set({
            characterId: "fox",
            createdAt: new Date(1),
          }).payload,
        ),
        payload: Schema.encodeSync(SchemaBinary.toCodec(BookmarkRow.payload))(
          BookmarkRow.set({
            characterId: "fox",
            createdAt: new Date(1),
          }).payload,
        ),
      })
      const bookmarkOps = yield* Bookmark.prepare({
        storeId: EventLogMessage.StoreId.make("bookmarks:alice"),
        entry: bookmarkEntry,
        conflicts: [],
      })
      expect(bookmarkOps).toEqual([
        {
          _tag: "set",
          row: {
            namespace: "bookmarks:alice",
            characterId: "fox",
            createdAt: new Date(1),
          },
        },
      ])

      const preferenceEntry = new EventJournal.Entry({
        id: EventJournal.makeEntryIdUnsafe({ msecs: 100 }),
        event: UserPreferenceAssignment.tag,
        primaryKey: UserPreferenceAssignment.primaryKey(
          UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: true,
          }).payload,
        ),
        payload: Schema.encodeSync(
          SchemaBinary.toCodec(UserPreferenceAssignment.payload),
        )(
          UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: true,
          }).payload,
        ),
      })
      const preferenceOps = yield* Preference.prepare({
        storeId: EventLogMessage.StoreId.make("preferences:alice"),
        entry: preferenceEntry,
        conflicts: [],
      })
      expect(preferenceOps).toEqual([
        {
          _tag: "set",
          row: {
            namespace: "preferences:alice",
            setting: "showMatureContent",
            value: true,
          },
        },
      ])
    }),
  )
})

describe("serviceful rows", () => {
  const Probe = Context.Service<{ readonly value: string }>("ProjectionProbe")
  const ProbeString = Schema.String.pipe(
    Schema.decodeTo(Schema.String, {
      decode: SchemaGetter.transformEffect<
        string,
        string,
        { readonly value: string }
      >((value) => Effect.map(Probe, (probe) => `${probe.value}:${value}`)),
      encode: SchemaGetter.transform((value: string) => value),
    }),
  )
  const ServiceRow = EventRow.make("ServiceRow.v1", {
    key: "id",
    schema: Schema.Struct({ id: Schema.NonEmptyString, name: ProbeString }),
  })
  // The storage row is a plain string field: only the EventRow payload decoder
  // needs the service, so the same output fields are stored without it.
  const ServiceTable = IndexedDbTable.make({
    name: "service-resource",
    schema: Schema.Struct({
      namespace: Schema.String,
      id: Schema.NonEmptyString,
      name: Schema.String,
    }),
    keyPath: ["namespace", "id"],
    indexes: { byNamespace: "namespace" },
  })
  const ServiceVersion = IndexedDbVersion.make(ServiceTable)
  const ServiceSchema = IndexedDbDatabase.make(ServiceVersion, (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(ServiceTable.tableName)
      yield* api.createIndex(ServiceTable.tableName, "byNamespace")
    }),
  )
  const ServiceProjection = Projection.eventRow(ServiceRow, {
    version: ServiceVersion,
    table: ServiceTable,
    schemaVersion: 1,
  })
  const withService = <A, E>(
    database: string,
    f: (
      qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<typeof ServiceVersion>,
    ) => Effect.Effect<A, E>,
  ): Effect.Effect<A> =>
    Effect.gen(function* () {
      const qb = yield* ServiceSchema.getQueryBuilder
      return yield* f(qb)
    }).pipe(
      Effect.provide(
        ServiceSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
      ),
      Effect.orDie,
    )

  it.live("keeps the decoding service requirement and executes it", () =>
    Effect.gen(function* () {
      const write = ServiceRow.set({ id: "fox", name: "Fox" })
      const entry = new EventJournal.Entry({
        id: EventJournal.makeEntryIdUnsafe({ msecs: 100 }),
        event: ServiceRow.tag,
        primaryKey: ServiceRow.primaryKey(write.payload),
        payload: Schema.encodeSync(SchemaBinary.toCodec(ServiceRow.payload))(
          write.payload,
        ),
      })
      const ops = yield* ServiceProjection.prepare({
        storeId: fixtureStoreId,
        entry,
        conflicts: [],
      }).pipe(Effect.provide(Layer.succeed(Probe, { value: "probe" })))
      expect(ops).toEqual([
        {
          _tag: "set",
          row: { namespace: fixtureNamespace, id: "fox", name: "probe:Fox" },
        },
      ])
    }),
  )

  it.live("stores the plain native row without the decoder service", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("service-storage")
      const row = {
        namespace: fixtureNamespace,
        id: "fox",
        name: "probe:Fox",
      }
      yield* withService(database, (qb) =>
        qb.withTransaction({
          tables: [ServiceTable.tableName],
          mode: "readwrite",
        })(
          ServiceProjection.writeRows(qb, fixtureNamespace, [
            { _tag: "upsert", row },
          ]),
        ),
      )
      expect(
        yield* withService(database, (qb) =>
          ServiceProjection.readRows(qb, fixtureNamespace),
        ),
      ).toEqual([row])
    }),
  )
})
