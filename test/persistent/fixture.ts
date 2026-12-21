import { IndexedDbTable } from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as BrowserReplica from "../../src/replication/BrowserReplica.ts"
import * as Definition from "../../src/replication/Definition.ts"
import * as Model from "../../src/replication/Model.ts"
import * as Mutation from "../../src/replication/Mutation.ts"
import * as Projection from "../../src/replication/projection/Projection.ts"
import { ProjectionReadError } from "../../src/replication/projection/ProjectionReadError.ts"
import * as Query from "../../src/replication/Query.ts"
import { prefixedStore } from "../../src/replication/ReplicaDescriptor.ts"
import * as ReplicaDescriptor from "../../src/replication/ReplicaDescriptor.ts"

/**
 * A complete ordinary persistent feature. It imports only the definition and
 * feature APIs plus its native table/schema: no projection owner, materializer,
 * runtime tag, control table, or journal binding appears here. Test harness
 * code composes the actual database and capability separately.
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

export const notePayload = (id: string, text: string) =>
  NoteRow.set({ id, text }).payload

export const WriteNote = Mutation.make(NoteRow.tag, {
  version: 1,
  event: NoteRow,
})

export const ReadNotes = Query.make("ReadNotes", {
  success: Schema.ReadonlyMap(Schema.String, NoteModel.schema),
  error: ProjectionReadError,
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

/** The settled feature declaration: native table/version plus consumption surface. */
export const NoteProjection = Projection.eventRow(NoteRow, {
  version: Projection.version(NoteProjectionTable),
  table: NoteProjectionTable,
  schemaVersion: 1,
})

const toNotes = (
  rows: ReadonlyArray<NoteProjectionRow>,
): ReadonlyMap<string, Note> =>
  new Map(rows.map((row) => [row.id, { id: row.id, text: row.text }]))

export const NoteServerHandlers = WriteNote.toLayer(
  Mutation.journalOnlyHandler(NoteRow),
)

/**
 * Ordinary handlers. The native write stays journal-only; the read uses the
 * feature's apply-first `all`, so it needs the feature service the persistent
 * constructor provides and nothing from the materializer/runtime.
 */
export const NoteHandlers = Layer.merge(
  NoteServerHandlers,
  ReadNotes.toLayer(
    Effect.map(
      NoteProjection.get,
      (projection) => () => projection.all.pipe(Effect.map(toNotes)),
    ),
  ),
)

/** The ordinary persistent vertical, composed entirely from feature declarations. */
export const NoteReplica = BrowserReplica.persistent(NoteDefinition, {
  name: "persistent-notes",
  descriptor: NoteDescriptor,
  projection: NoteProjection,
  handlers: NoteHandlers,
  compaction: NoteCompaction,
})
