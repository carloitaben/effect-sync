import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventRow } from "effect/eventlog"
import type { EventJournal } from "effect/eventlog"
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
  CharacterRow,
  OutfitRow,
  characterIdFromStoreId,
  storeIdFor,
} from "./Character.ts"
import {
  CharacterProjectionKey,
  CharacterProjectionTable,
  applyCharacterPresence,
  type CharacterPresence,
  type CharacterProjectionPayload,
  type CharacterProjectionRow,
} from "./CharacterProjection.ts"

/** Decode before the native handler so malformed payloads stay typed. */
const prepareError = (cause: unknown) =>
  new ProjectionError({ operation: "prepare", cause })

const decodeCharacterPayload = Schema.decodeUnknownEffect(
  SchemaBinary.toCodec(CharacterRow.payload),
)
const decodeOutfitPayload = Schema.decodeUnknownEffect(
  SchemaBinary.toCodec(OutfitRow.payload),
)

const presenceOf = (
  current: CharacterProjectionRow | undefined,
): CharacterPresence | undefined =>
  current?.payload._tag === "character" ? current.payload.presence : undefined

const presenceRow = (
  namespace: string,
  presence: CharacterPresence,
): CharacterProjectionRow => ({
  namespace,
  rowKey: CharacterProjectionKey,
  payload: { _tag: "character", presence },
})

const outfitRow = (
  namespace: string,
  payload: Extract<CharacterProjectionPayload, { readonly _tag: "outfit" }>,
): CharacterProjectionRow => ({
  namespace,
  rowKey: OutfitRow.keyOf({
    characterId: payload.characterId,
    id: payload.id,
  }),
  payload,
})

type CharacterDomain = ProjectionDomain<CharacterProjectionRow>

/**
 * Native EventRow adapter for one character journal. Character presence folds
 * through a `modify` prepared operation so pre-base patches and removals keep
 * their domain meaning; the native handler still resolves per-field conflicts.
 * Outfits use their declared native key, `OutfitRow.keyOf`, as the physical row
 * key. A patch never creates a row.
 */
export const CharacterProjectionDomain: CharacterDomain = {
  schemaVersion: 1,
  table: CharacterProjectionTable.tableName,
  isRelevant: (entry) =>
    entry.event === CharacterRow.tag || entry.event === OutfitRow.tag,
  keyOf: (row) => row.rowKey,
  prepare: ({ storeId, entry, conflicts }) =>
    Effect.gen(function* () {
      const namespace = String(storeId)
      const ops: Array<ProjectionRowOp<CharacterProjectionRow>> = []
      const decodedConflictsFor = <A>(
        decode: (payload: Uint8Array) => Effect.Effect<A, ProjectionError>,
      ) =>
        Effect.forEach(conflicts, (conflict) =>
          Effect.map(decode(conflict.payload), (payload) => ({
            entry: conflict,
            payload,
          })),
        )
      if (entry.event === CharacterRow.tag) {
        const decode = (payload: Uint8Array) =>
          decodeCharacterPayload(payload).pipe(Effect.mapError(prepareError))
        const payload = yield* decode(entry.payload)
        const decodedConflicts = yield* decodedConflictsFor(decode)
        yield* EventRow.handler(CharacterRow, {
          set: (row) =>
            Effect.sync(() => {
              ops.push({
                _tag: "modify",
                key: CharacterProjectionKey,
                reduce: () => presenceRow(namespace, { _tag: "base", row }),
              })
            }),
          patch: (_id, fields) =>
            Effect.sync(() => {
              ops.push({
                _tag: "modify",
                key: CharacterProjectionKey,
                reduce: (current) =>
                  presenceRow(
                    namespace,
                    applyCharacterPresence(presenceOf(current), {
                      _tag: "patch",
                      fields,
                    }),
                  ),
              })
            }),
          remove: () =>
            Effect.sync(() => {
              ops.push({
                _tag: "modify",
                key: CharacterProjectionKey,
                reduce: (current) =>
                  presenceRow(
                    namespace,
                    applyCharacterPresence(presenceOf(current), {
                      _tag: "remove",
                    }),
                  ),
              })
            }),
        })({
          storeId,
          entry,
          // The handler re-decodes the stored entry itself; these pre-decoded
          // values only carry its typed payload and full-journal conflicts.
          payload,
          conflicts: decodedConflicts,
        }).pipe(
          Effect.mapError(
            (cause) => new ProjectionError({ operation: "prepare", cause }),
          ),
        )
      } else if (entry.event === OutfitRow.tag) {
        const decode = (payload: Uint8Array) =>
          decodeOutfitPayload(payload).pipe(Effect.mapError(prepareError))
        const payload = yield* decode(entry.payload)
        const decodedConflicts = yield* decodedConflictsFor(decode)
        yield* EventRow.handler(OutfitRow, {
          set: (row) =>
            Effect.sync(() => {
              ops.push({
                _tag: "set",
                row: outfitRow(namespace, { _tag: "outfit", ...row }),
              })
            }),
          patch: (key, fields) =>
            Effect.sync(() => {
              ops.push({
                _tag: "modify",
                key: OutfitRow.keyOf(key),
                reduce: (current) => {
                  if (current === undefined) return current
                  if (current.payload._tag !== "outfit") return current
                  return {
                    ...current,
                    payload: { ...current.payload, ...fields },
                  }
                },
              })
            }),
          remove: (key) =>
            Effect.sync(() => {
              ops.push({ _tag: "remove", key: OutfitRow.keyOf(key) })
            }),
        })({
          storeId,
          entry,
          payload,
          conflicts: decodedConflicts,
        }).pipe(
          Effect.mapError(
            (cause) => new ProjectionError({ operation: "prepare", cause }),
          ),
        )
      }
      return ops
    }),
  readRows: (qb, namespace) =>
    qb
      .from(CharacterProjectionTable.tableName)
      .select("byNamespace")
      .equals(namespace)
      .pipe(
        Effect.mapError(
          (cause) => new ProjectionError({ operation: "read", cause }),
        ),
      ),
  readRow: (qb, namespace, key) =>
    qb
      .from(CharacterProjectionTable.tableName)
      .select()
      .equals([namespace, key])
      .pipe(
        Effect.mapBoth({
          onSuccess: (rows) => rows[0],
          onFailure: (cause) =>
            new ProjectionError({ operation: "read", cause }),
        }),
      ),
  clearRows: (qb, namespace) =>
    qb
      .from(CharacterProjectionTable.tableName)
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
      (change) =>
        change._tag === "upsert"
          ? qb.from(CharacterProjectionTable.tableName).upsert(change.row)
          : qb
              .from(CharacterProjectionTable.tableName)
              .delete()
              .equals([namespace, change.key]),
      { discard: true },
    ).pipe(
      Effect.mapError(
        (cause) => new ProjectionError({ operation: "apply", cause }),
      ),
    ),
}

/**
 * The character vertical on top of the account-scoped materialization seam.
 * The resource key is the bound character ID, parsed from the physical store ID;
 * the account is bound by the composition root that owns the per-account
 * projection database, so this seam never needs an ambient account token.
 */
export const makeCharacterProjection = (options: {
  readonly owner: AccountProjection<typeof AccountProjectionVersion>
  readonly journal: EventJournal.EventJournal["Service"]
  readonly characterId: string
}): Effect.Effect<
  ProjectionMaterializer<CharacterProjectionRow>,
  ProjectionBindingError
> =>
  makeProjectionMaterializer({
    owner: options.owner,
    journal: options.journal,
    storeId: storeIdFor(options.characterId),
    binding: {
      parse: characterIdFromStoreId,
      resourceKey: options.characterId,
    },
    domain: CharacterProjectionDomain,
  })
