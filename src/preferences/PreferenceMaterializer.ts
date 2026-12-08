import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventRow } from "effect/eventlog"
import type { EventJournal } from "effect/eventlog"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import type { AccountProjection } from "../replication/AccountProjection.ts"
import type { AccountProjectionVersion } from "../replication/AccountProjectionSchema.ts"
import {
  ProjectionError,
  makeProjectionMaterializer,
  type ProjectionBindingError,
  type ProjectionDomain,
  type ProjectionMaterializer,
  type ProjectionRowOp,
} from "../replication/ProjectionMaterializer.ts"
import {
  PreferenceProjectionTable,
  type PreferenceProjectionRow,
} from "./PreferenceProjection.ts"
import {
  PreferenceStore,
  UserPreferenceAssignment,
  UserPreferenceSetting,
} from "./Preferences.ts"

const decodePayload = Schema.decodeUnknownEffect(
  SchemaBinary.toCodec(UserPreferenceAssignment.payload),
)

/** Physical row keys are typed strings; only 3 declared settings are writable. */
const decodeSetting = Schema.decodeUnknownOption(UserPreferenceSetting)

const decode = (payload: Uint8Array) =>
  decodePayload(payload).pipe(
    Effect.mapError(
      (cause) => new ProjectionError({ operation: "prepare", cause }),
    ),
  )

type PreferenceDomain = ProjectionDomain<PreferenceProjectionRow>

/**
 * Native EventRow adapter for the account preference journal. It reuses the
 * existing `UserPreferenceAssignment.v1` set/patch/remove schema and stores one
 * row per explicit assignment. Native handler semantics are preserved: a
 * `patch` updates an existing assignment and never creates one, and a `remove`
 * deletes the row instead of writing a default. Defaults are merged only when a
 * full preference record is read.
 */
export const PreferenceProjectionDomain: PreferenceDomain = {
  schemaVersion: 1,
  table: PreferenceProjectionTable.tableName,
  isRelevant: (entry) => entry.event === UserPreferenceAssignment.tag,
  keyOf: (row) => row.setting,
  prepare: ({ storeId, entry, conflicts }) =>
    Effect.gen(function* () {
      // Decode before the native handler so malformed payloads stay typed
      // projection failures instead of defects.
      const payload = yield* decode(entry.payload)
      const decodedConflicts = yield* Effect.forEach(conflicts, (conflict) =>
        Effect.map(decode(conflict.payload), (payload) => ({
          entry: conflict,
          payload,
        })),
      )
      const ops: Array<ProjectionRowOp<PreferenceProjectionRow>> = []
      yield* EventRow.handler(UserPreferenceAssignment, {
        set: (row) =>
          Effect.sync(() => {
            ops.push({
              _tag: "set",
              row: {
                namespace: String(storeId),
                setting: row.setting,
                value: row.value,
              },
            })
          }),
        patch: (key, fields) =>
          Effect.sync(() => {
            ops.push({ _tag: "patch", key, fields })
          }),
        remove: (key) =>
          Effect.sync(() => {
            ops.push({ _tag: "remove", key })
          }),
      })({
        storeId,
        entry,
        // The handler re-decodes the stored entry itself; these pre-decoded
        // values only carry its typed view of the validated payload and
        // full-journal conflicts.
        payload,
        conflicts: decodedConflicts,
      })
      return ops
    }),
  readRows: (qb, namespace) =>
    qb
      .from(PreferenceProjectionTable.tableName)
      .select("byNamespace")
      .equals(namespace)
      .pipe(
        Effect.mapError(
          (cause) => new ProjectionError({ operation: "read", cause }),
        ),
      ),
  readRow: (qb, namespace, key) => {
    const setting = decodeSetting(key)
    if (Option.isNone(setting)) return Effect.undefined
    return qb
      .from(PreferenceProjectionTable.tableName)
      .select()
      .equals([namespace, setting.value])
      .pipe(
        Effect.mapBoth({
          onSuccess: (rows) => rows[0],
          onFailure: (cause) =>
            new ProjectionError({ operation: "read", cause }),
        }),
      )
  },
  clearRows: (qb, namespace) =>
    qb
      .from(PreferenceProjectionTable.tableName)
      .delete("byNamespace")
      .equals(namespace)
      .pipe(
        Effect.mapError(
          (cause) => new ProjectionError({ operation: "rebuild", cause }),
        ),
      ),
  writeRows: (qb, namespace, changes) =>
    Effect.forEach(
      changes,
      (change) => {
        if (change._tag === "upsert")
          return qb.from(PreferenceProjectionTable.tableName).upsert(change.row)
        const setting = decodeSetting(change.key)
        if (Option.isNone(setting)) return Effect.void
        return qb
          .from(PreferenceProjectionTable.tableName)
          .delete()
          .equals([namespace, setting.value])
      },
      { discard: true },
    ).pipe(
      Effect.mapError(
        (cause) => new ProjectionError({ operation: "apply", cause }),
      ),
    ),
}

/** The preference vertical on top of the account-scoped materialization seam. */
export const makePreferenceProjection = (options: {
  readonly account: string
  readonly owner: AccountProjection<typeof AccountProjectionVersion>
  readonly journal: EventJournal.EventJournal["Service"]
}): Effect.Effect<
  ProjectionMaterializer<PreferenceProjectionRow>,
  ProjectionBindingError
> =>
  makeProjectionMaterializer({
    owner: options.owner,
    journal: options.journal,
    storeId: PreferenceStore.make(options.account),
    binding: {
      parse: PreferenceStore.parse,
      resourceKey: options.account,
    },
    domain: PreferenceProjectionDomain,
  })
