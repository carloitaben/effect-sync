import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage, EventRow } from "effect/eventlog"
import * as Ref from "effect/Ref"
import * as Schema from "effect/Schema"
import type { AppProjectionVersion } from "../src/app/AppDatabase.ts"
import {
  PreferenceProjection,
  PreferenceProjectionTable,
  PreferenceProjectionVersion,
  type PreferenceProjectionRow,
} from "../src/preferences/PreferenceProjection.ts"
import {
  PreferenceStore,
  UserPreferenceAssignment,
  type UserPreferenceSetting,
} from "../src/preferences/Preferences.ts"
import {
  makeProjectionDatabase,
  type AccountProjection,
} from "../src/replication/browser/AccountProjection.ts"
import { conflictsFor } from "../src/replication/JournalReplay.ts"
import {
  makeProjectionMaterializer,
  type ProjectionBindingError,
  type ProjectionMaterializer,
} from "../src/replication/projection/ProjectionMaterializer.ts"
import { ProjectionControls } from "../src/replication/projection/ProjectionSchema.ts"
import { withSchema } from "./bookmark-materializer-harness.ts"

export {
  importRemote,
  inspectMeta,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  uniqueDatabase,
} from "./bookmark-materializer-harness.ts"

/**
 * Test-only low-level adapter. Production no longer owns a preference
 * materializer factory: the ordinary persistent replica builds it from the
 * settled `PreferenceProjection` declaration.
 */
export const preferenceMaterializer = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof AppProjectionVersion>
  readonly journal: EventJournal.EventJournal["Service"]
}): Effect.Effect<
  ProjectionMaterializer<PreferenceProjectionRow>,
  ProjectionBindingError
> =>
  makeProjectionMaterializer({
    owner: {
      use: (f) =>
        makeProjectionDatabase(options.owner).use(PreferenceProjectionVersion)(
          f,
        ),
    },
    journal: options.journal,
    storeId: PreferenceStore.make(options.account),
    binding: { parse: PreferenceStore.parse, resourceKey: options.account },
    controls: ProjectionControls,
    domain: PreferenceProjection,
  })

export type Assignment = {
  readonly setting: UserPreferenceSetting
  readonly value: boolean
}

type AssignmentPayload = typeof UserPreferenceAssignment.payload.Type

const encode = Schema.encodeSync(
  SchemaBinary.toCodec(UserPreferenceAssignment.payload),
)
const decode = Schema.decodeUnknownEffect(
  SchemaBinary.toCodec(UserPreferenceAssignment.payload),
)

export const assignment = (
  setting: UserPreferenceSetting,
  value: boolean,
): Assignment => ({ setting, value })

const entry = (payload: AssignmentPayload) => ({
  event: UserPreferenceAssignment.tag,
  primaryKey: UserPreferenceAssignment.primaryKey(payload),
  payload: encode(payload),
})

export const writeLocal = (
  journal: EventJournal.EventJournal["Service"],
  [first, ...rest]: [AssignmentPayload, ...Array<AssignmentPayload>],
) =>
  journal.writeMany({
    entries: [entry(first), ...rest.map(entry)],
    effect: () => Effect.void,
  })

export const remoteEntry = (
  msecs: number,
  remoteSequence: number,
  payload: AssignmentPayload,
) =>
  new EventJournal.RemoteEntry({
    remoteSequence,
    entry: new EventJournal.Entry({
      id: EventJournal.makeEntryIdUnsafe({ msecs }),
      event: UserPreferenceAssignment.tag,
      primaryKey: UserPreferenceAssignment.primaryKey(payload),
      payload: encode(payload),
    }),
  })

export const inspectPreferenceRows = (database: string, namespace: string) =>
  withSchema(database, (qb) =>
    qb
      .from(PreferenceProjectionTable.tableName)
      .select("byNamespace")
      .equals(namespace),
  )

/** Read the raw durable rows, bypassing the table schema decoder. */
export const readRawPreferenceRows = (database: string) =>
  Effect.callback<ReadonlyArray<unknown>, never>((resume) => {
    const request = indexedDB.open(database)
    request.onerror = () => resume(Effect.die(request.error))
    request.onsuccess = () => {
      const connection = request.result
      const read = connection
        .transaction(PreferenceProjectionTable.tableName, "readonly")
        .objectStore(PreferenceProjectionTable.tableName)
        .getAll()
      read.onerror = () => {
        connection.close()
        resume(Effect.die(read.error))
      }
      read.onsuccess = () => {
        connection.close()
        resume(Effect.succeed(read.result as ReadonlyArray<unknown>))
      }
    }
  })

export const writeRawPreferenceRow = (
  database: string,
  row: Record<string, unknown>,
) =>
  Effect.callback<void, never>((resume) => {
    const request = indexedDB.open(database)
    request.onerror = () => resume(Effect.die(request.error))
    request.onsuccess = () => {
      const connection = request.result
      const transaction = connection.transaction(
        PreferenceProjectionTable.tableName,
        "readwrite",
      )
      transaction.objectStore(PreferenceProjectionTable.tableName).put(row)
      transaction.oncomplete = () => {
        connection.close()
        resume(Effect.void)
      }
      transaction.onerror = () => {
        connection.close()
        resume(Effect.die(transaction.error))
      }
    }
  })

/**
 * Independent in-memory cold replay with the native EventRow handler over a
 * plain keyed Map. It is an oracle for the materializer, not a shared prepare
 * implementation: the folding is written separately from
 * `PreferenceProjection`.
 */
export const coldReplay = (
  journal: EventJournal.EventJournal["Service"],
  storeId: EventLogMessage.StoreId,
) =>
  Effect.gen(function* () {
    const rows = yield* Ref.make<ReadonlyMap<UserPreferenceSetting, boolean>>(
      new Map(),
    )
    const handler = EventRow.handler(UserPreferenceAssignment, {
      set: (row) =>
        Ref.update(rows, (current) =>
          new Map(current).set(row.setting, row.value),
        ),
      patch: (key, fields) =>
        Ref.update(rows, (current) => {
          if (fields.value === undefined || !current.has(key)) return current
          return new Map(current).set(key, fields.value)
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
          if (entry.event !== UserPreferenceAssignment.tag) return
          const payload = yield* decode(entry.payload)
          const conflicts = yield* Effect.forEach(
            conflictsFor(entries, entry),
            (conflict) =>
              Effect.map(decode(conflict.payload), (payload) => ({
                entry: conflict,
                payload,
              })),
          )
          yield* handler({ storeId, entry, payload, conflicts })
        }),
      { discard: true },
    )
    return yield* Ref.get(rows)
  }).pipe(Effect.orDie)
