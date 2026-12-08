import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbTable,
} from "@effect/platform-browser"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import type { AccountProjection } from "../../src/replication/browser/AccountProjection.ts"
import * as BrowserReplica from "../../src/replication/BrowserReplica.ts"
import * as Definition from "../../src/replication/Definition.ts"
import * as Model from "../../src/replication/Model.ts"
import * as Mutation from "../../src/replication/Mutation.ts"
import { journalOnlyHandler } from "../../src/replication/projection/MemoryProjection.ts"
import * as Projection from "../../src/replication/projection/Projection.ts"
import { makeProjectionMaterializer } from "../../src/replication/projection/ProjectionMaterializer.ts"
import {
  makeProjectionRuntime,
  type ProjectionRuntimeShape,
} from "../../src/replication/projection/ProjectionRuntime.ts"
import {
  ProjectionMetaTable,
  ProjectionProgressTable,
  projectionVersion,
} from "../../src/replication/projection/ProjectionSchema.ts"
import * as Query from "../../src/replication/Query.ts"
import { prefixedStore } from "../../src/replication/ReplicaDescriptor.ts"
import * as ReplicaDescriptor from "../../src/replication/ReplicaDescriptor.ts"
import type { ReplicaPlatform } from "../../src/replication/ReplicaPlatform.ts"

/**
 * A complete test-only vertical. It exercises the ordinary persistent
 * composition without importing the application's schema, database version, or
 * projection owner: its native version contains only its own row table plus the
 * shared control tables.
 */

export const Note = Schema.Struct({
  id: Schema.NonEmptyString,
  text: Schema.String,
})
export type Note = typeof Note.Type

const NoteModel = Model.make("Note", {
  version: 1,
  key: Note.fields.id,
  schema: Note,
})

export const NoteRow = EventRow.make("NoteRow.v1", {
  key: "id",
  schema: NoteModel.schema,
})

export const WriteNote = Mutation.make(NoteRow.tag, {
  version: 1,
  event: NoteRow,
})

export const ReadNotes = Query.make("ReadNotes", {
  success: Schema.ReadonlyMap(Schema.String, NoteModel.schema),
})

export const NoteDefinition = Definition.make({
  version: 1,
  models: [NoteModel],
  mutations: [WriteNote],
  queries: [ReadNotes],
})

export const NoteEvents = WriteNote.eventGroup
export const NoteCompaction = EventRow.compaction(NoteEvents, NoteRow)
export const NoteStore = prefixedStore("persistent-notes")
export const NoteDescriptor = ReplicaDescriptor.make({
  events: NoteEvents,
  store: NoteStore,
})

export const NoteProjectionTable = IndexedDbTable.make({
  name: "persistent-note-resource",
  schema: Schema.Struct({
    namespace: Schema.String,
    ...Note.fields,
  }),
  keyPath: ["namespace", "id"],
  indexes: { byNamespace: "namespace" },
})

export type NoteProjectionRow = Schema.Schema.Type<
  typeof NoteProjectionTable.tableSchema
>

/** Independent native version: one resource table plus the control tables. */
export const NoteProjectionVersion = projectionVersion(NoteProjectionTable)

export const NoteProjectionControls = {
  meta: ProjectionMetaTable.tableName,
  progress: ProjectionProgressTable.tableName,
} as const

export const NoteProjectionSchema = IndexedDbDatabase.make(
  NoteProjectionVersion,
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(NoteProjectionTable.tableName)
      yield* api.createIndex(NoteProjectionTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionProgressTable.tableName)
      yield* api.createIndex(ProjectionProgressTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionMetaTable.tableName)
    }),
)

export const NoteDomain = Projection.eventRow(NoteRow, {
  version: NoteProjectionVersion,
  table: NoteProjectionTable,
  schemaVersion: 1,
})

export class NoteProjectionRuntime extends Context.Service<
  NoteProjectionRuntime,
  ProjectionRuntimeShape<NoteProjectionRow>
>()("PersistentFixture/NoteProjectionRuntime") {}

export const makeNoteRuntime = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof NoteProjectionVersion>
  readonly platform: ReplicaPlatform
}) => {
  const storeId = NoteStore.make(options.account)
  return makeProjectionRuntime({
    label: "persistent-note",
    owner: options.owner,
    platform: options.platform,
    journalDatabase: NoteStore.journalDatabase(options.account),
    makeMaterializer: (journal) =>
      makeProjectionMaterializer({
        owner: options.owner,
        journal,
        storeId,
        binding: { parse: NoteStore.parse, resourceKey: options.account },
        controls: NoteProjectionControls,
        domain: NoteDomain,
      }),
  })
}

const toNotes = (
  rows: ReadonlyArray<NoteProjectionRow>,
): ReadonlyMap<string, Note> =>
  new Map(rows.map((row) => [row.id, { id: row.id, text: row.text }]))

export const NotePersistentHandlers = Layer.merge(
  WriteNote.toLayer(journalOnlyHandler(NoteRow)),
  ReadNotes.toLayer(
    Effect.map(
      NoteProjectionRuntime,
      (runtime) => () => runtime.all.pipe(Effect.orDie, Effect.map(toNotes)),
    ),
  ),
)

export const NoteServerHandlers = WriteNote.toLayer(journalOnlyHandler(NoteRow))

const resource = {
  name: "persistent-notes",
  resource: NoteDescriptor.resource,
  compaction: NoteCompaction,
}

/** The ordinary persistent vertical composed through the shared constructor. */
export const NoteReplica = {
  layer: <E, R>(owner: Layer.Layer<BrowserReplica.Owner, E, R>) =>
    BrowserReplica.persistent(BrowserReplica.accountResource(owner, resource), {
      name: resource.name,
      definition: NoteDefinition,
      runtime: {
        service: NoteProjectionRuntime,
        make: makeNoteRuntime,
      },
      handlers: NotePersistentHandlers,
      locals: Layer.empty,
    }),
}

export const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let counter = 0
export const uniqueDatabase = (label: string) =>
  `persistent-vertical-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`
