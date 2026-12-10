import { IndexedDbDatabase, IndexedDbTable } from "@effect/platform-browser"
import { describe, expect, expectTypeOf, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal, EventRow } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Projection from "../../src/replication/projection/Projection.ts"
import {
  ProjectionMetaTable,
  ProjectionProgressTable,
} from "../../src/replication/projection/ProjectionSchema.ts"
import {
  NoteProjection,
  NoteProjectionTable,
  NoteRow,
  NoteStore,
} from "./fixture.ts"
import {
  account,
  normalizedError,
  openOwner,
  openWithSchema,
  platformFor,
  uniqueDatabase,
} from "./harness.ts"

/** Same decoded row as the note table, but a different native table literal. */
const SiblingNoteTable = IndexedDbTable.make({
  name: "persistent-note-sibling",
  schema: NoteProjectionTable.tableSchema,
  keyPath: ["namespace", "id"],
  indexes: { byNamespace: "namespace" },
})

const SiblingNoteProjection = Projection.eventRow(NoteRow, {
  version: Projection.version(SiblingNoteTable),
  table: SiblingNoteTable,
  schemaVersion: 1,
})

/** Negative control: a different table *and* row. */
const OtherRow = EventRow.make("OtherRow.v1", {
  key: "id",
  schema: Schema.Struct({ id: Schema.NonEmptyString, label: Schema.String }),
})
const OtherTable = IndexedDbTable.make({
  name: "persistent-other-resource",
  schema: Schema.Struct({
    namespace: Schema.String,
    ...OtherRow.schema.fields,
  }),
  keyPath: ["namespace", "id"],
  indexes: { byNamespace: "namespace" },
})
const OtherProjection = Projection.eventRow(OtherRow, {
  version: Projection.version(OtherTable),
  table: OtherTable,
  schemaVersion: 1,
})

describe("projection service identity", () => {
  it("keys the service by the native table literal, not only the row", () => {
    type NoteService = Context.Service.Identifier<typeof NoteProjection.service>
    type SiblingService = Context.Service.Identifier<
      typeof SiblingNoteProjection.service
    >
    type NoteRowType = Effect.Success<typeof NoteProjection.all>[number]
    // Both projections decode the same row shape, but their provided service
    // identities differ: one can never close the other's read surface.
    expectTypeOf<SiblingService>().not.toMatchTypeOf<NoteService>()
    expectTypeOf<
      Extract<Effect.Services<typeof SiblingNoteProjection.all>, NoteService>
    >().toEqualTypeOf<never>()
    // Negative controls: neither the same-row sibling nor a projection with a
    // different row and table can be closed by the note service.
    type NoteRequirements = Effect.Services<typeof NoteProjection.all>
    expectTypeOf<
      Extract<NoteRequirements, SiblingService>
    >().toEqualTypeOf<never>()
    expectTypeOf<
      Extract<Effect.Services<typeof OtherProjection.all>, NoteService>
    >().toEqualTypeOf<never>()
    expectTypeOf<
      Extract<NoteRequirements, NoteService>
    >().toEqualTypeOf<NoteService>()
    // `get` is the validated accessor for this exact definition.
    expectTypeOf<
      Effect.Success<typeof SiblingNoteProjection.get>
    >().toEqualTypeOf<
      Projection.ProjectionService<"persistent-note-sibling", NoteRowType>
    >()
    expectTypeOf<
      Effect.Error<typeof SiblingNoteProjection.get>
    >().toEqualTypeOf<Projection.ProjectionProviderMismatch>()
  })
})

describe("projection definition service", () => {
  it.effect("rejects a same-key provider from a different definition", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const owner = yield* openOwner(uniqueDatabase("isolation"))
        const service = yield* NoteProjection.build({
          database: owner.database,
          platform: platformFor(journal),
          journalDatabase: NoteStore.journalDatabase(account),
          storeId: NoteStore.make(account),
          binding: { parse: NoteStore.parse, resourceKey: account },
        })
        // Same table name, therefore the same Context key, but a different
        // contract instance (schema version): the provider must be rejected.
        const Other = Projection.eventRow(NoteRow, {
          version: Projection.version(NoteProjectionTable),
          table: NoteProjectionTable,
          schemaVersion: 2,
        })
        const context = yield* Layer.build(
          Layer.succeed(Other.service, service),
        )
        const failed = yield* Other.all.pipe(
          Effect.provide(context),
          Effect.exit,
        )
        expect(normalizedError(failed)).toMatchObject({
          _tag: "ProjectionProviderMismatch",
          table: NoteProjectionTable.tableName,
        })

        // The correct service still works through its own definition, and its
        // validated accessor returns exactly that provider.
        expect(
          yield* NoteProjection.all.pipe(
            Effect.provideService(NoteProjection.service, service),
          ),
        ).toEqual([])
        expect(
          yield* NoteProjection.get.pipe(
            Effect.provideService(NoteProjection.service, service),
          ),
        ).toBe(service)
        const rejectedGet = yield* Other.get.pipe(
          Effect.provide(context),
          Effect.exit,
        )
        expect(normalizedError(rejectedGet)).toMatchObject({
          _tag: "ProjectionProviderMismatch",
          table: NoteProjectionTable.tableName,
        })

        yield* Scope.close(owner.scope, Exit.void)
      }),
    ),
  )
})

describe("projection definition R capture", () => {
  class DecodeService extends Context.Service<DecodeService, string>()(
    "PersistentProjectionTest/DecodeService",
  ) {}

  const DecodedTable = IndexedDbTable.make({
    name: "persistent-decoded-resource",
    schema: Schema.Struct({
      namespace: Schema.String,
      id: Schema.NonEmptyString,
      text: Schema.String,
    }),
    keyPath: ["namespace", "id"],
    indexes: { byNamespace: "namespace" },
  })

  const DecodedVersion = Projection.version(DecodedTable)
  const DecodedStoreId = NoteStore.make(account)

  const DecodedProjection = Projection.make({
    version: DecodedVersion,
    table: DecodedTable,
    schemaVersion: 1,
    isRelevant: (entry) => entry.event === "DecodedRow.v1",
    keyOf: (row) => row.id,
    prepare: ({ storeId }) =>
      Effect.map(DecodeService, (suffix) => [
        {
          _tag: "set" as const,
          row: { namespace: String(storeId), id: "decoded", text: suffix },
        },
      ]),
  })

  const DecodedSchema = IndexedDbDatabase.make(DecodedVersion, (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(DecodedTable.tableName)
      yield* api.createIndex(DecodedTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionProgressTable.tableName)
      yield* api.createIndex(ProjectionProgressTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionMetaTable.tableName)
    }),
  )

  it("carries the custom prepare's environment into the built service", () => {
    type Requirements = Effect.Services<
      ReturnType<typeof DecodedProjection.build>
    >
    expectTypeOf<
      Extract<Requirements, DecodeService>
    >().toEqualTypeOf<DecodeService>()
  })

  it.effect(
    "captures the decoding service once when building the service",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const journal = yield* EventJournal.makeMemory
          const owner = yield* openWithSchema(
            uniqueDatabase("decoding"),
            DecodedSchema,
          )
          yield* journal.writeMany({
            entries: [
              {
                event: "DecodedRow.v1",
                primaryKey: "decoded",
                payload: new Uint8Array(),
              },
            ],
            effect: () => Effect.void,
          })
          const runtime = yield* DecodedProjection.build({
            database: owner.database,
            platform: platformFor(journal),
            journalDatabase: "persistent-decoded-journal",
            storeId: DecodedStoreId,
            binding: { parse: () => account, resourceKey: account },
          }).pipe(Effect.provideService(DecodeService, "decoded"))
          // `all` no longer requires DecodeService: it was captured at build.
          const rows = yield* runtime.all
          expect(rows).toEqual([
            {
              namespace: String(DecodedStoreId),
              id: "decoded",
              text: "decoded",
            },
          ])
          yield* Scope.close(owner.scope, Exit.void)
        }),
      ),
  )
})
