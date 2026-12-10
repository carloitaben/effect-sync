import { IndexedDbTable } from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventRow } from "effect/eventlog"
import * as Schema from "effect/Schema"
import * as Projection from "../replication/projection/Projection.ts"
import { Character, CharacterRow, OutfitRow } from "./Character.ts"
import { Outfit } from "./Outfit.ts"

/** Non-key scalar fields a journal patch can write. */
const PatchedFields = Schema.Struct({
  name: Schema.optionalKey(Character.fields.name),
  species: Schema.optionalKey(Character.fields.species),
  status: Schema.optionalKey(Character.fields.status),
  isArchived: Schema.optionalKey(Character.fields.isArchived),
})

export type PatchedFields = typeof PatchedFields.Type

/**
 * Journal-derived character presence. Only the durable journal, never the
 * trusted bootstrap seed, decides this value:
 *
 * - `base`: a set established the row, with later non-conflicting patches merged.
 * - `patched`: fields arrived before any base; they are kept only to compose
 *   over a trusted bootstrap base and never make a character on their own.
 * - `removed`: a remove decided the character is gone. Later patches cannot
 *   resurrect it or enable bootstrap; only a later set can establish a base.
 */
export const CharacterPresence = Schema.Union([
  Schema.TaggedStruct("base", { row: Character }),
  Schema.TaggedStruct("patched", { fields: PatchedFields }),
  Schema.TaggedStruct("removed", {}),
])

export type CharacterPresence = typeof CharacterPresence.Type

/** One resolved journal write applied to character presence. */
export type CharacterPresenceChange =
  | { readonly _tag: "set"; readonly row: Character }
  | { readonly _tag: "patch"; readonly fields: PatchedFields }
  | { readonly _tag: "remove" }

/**
 * Journal presence semantics shared by the persistent materializer and the
 * explicit memory adapter: a set establishes/replaces a base, a patch never
 * creates a base or resurrects a removal, and a remove is final until a newer
 * set in journal order. Native EventRow handlers still resolve conflicts.
 */
export const applyCharacterPresence = (
  current: CharacterPresence | undefined,
  change: CharacterPresenceChange,
): CharacterPresence => {
  switch (change._tag) {
    case "set":
      return { _tag: "base", row: change.row }
    case "remove":
      return { _tag: "removed" }
    case "patch":
      if (current === undefined)
        return { _tag: "patched", fields: change.fields }
      switch (current._tag) {
        case "base":
          return { _tag: "base", row: { ...current.row, ...change.fields } }
        case "patched":
          return {
            _tag: "patched",
            fields: { ...current.fields, ...change.fields },
          }
        case "removed":
          return current
      }
  }
}

/** Where a displayed character came from; `none` means no base is known yet. */
export type CharacterProvenance = "journal" | "bootstrap" | "none"

export interface ResolvedCharacter {
  readonly character: Character | undefined
  readonly provenance: CharacterProvenance
}

/**
 * Compose journal presence with the non-authoritative trusted bootstrap
 * seed/cache. This adds no synthetic journal entry and makes the cache no
 * authority: a journal base wins, a journal removal is final even when a seed
 * exists, and pre-base patches only dress a trusted seed. The runtime keeps the
 * existing directory display order (pending/awaiting-canonical overlays before
 * the snapshot); this is provenance only.
 */
export const resolveCharacter = (
  presence: CharacterPresence | undefined,
  bootstrap: Character | undefined,
): ResolvedCharacter => {
  if (presence === undefined)
    return bootstrap === undefined
      ? { character: undefined, provenance: "none" }
      : { character: bootstrap, provenance: "bootstrap" }
  switch (presence._tag) {
    case "base":
      return { character: presence.row, provenance: "journal" }
    case "removed":
      return { character: undefined, provenance: "journal" }
    case "patched":
      return bootstrap === undefined
        ? { character: undefined, provenance: "none" }
        : {
            character: { ...bootstrap, ...presence.fields },
            provenance: "bootstrap",
          }
  }
}

/** Reserved physical row key for the one character presence row per namespace. */
const CharacterProjectionKey = "character"

/**
 * Physical row payload for the character journal resource: either the
 * character presence or one outfit. Outfits keep their native `OutfitRow.keyOf`
 * primary key as `rowKey`, so the reserved character key and JSON outfit keys
 * cannot collide.
 */
const CharacterProjectionPayload = Schema.Union([
  Schema.TaggedStruct("character", { presence: CharacterPresence }),
  Schema.TaggedStruct("outfit", Outfit.fields),
])

type CharacterProjectionPayload = typeof CharacterProjectionPayload.Type

/**
 * Journal-derived character and outfit rows for the account projection.
 *
 * One row per `[namespace, rowKey]` shares the existing single-table
 * materialization: one applied progress set and one revision per character
 * journal. `rowKey` is the reserved character key or the native outfit key; the
 * `payload` tag keeps both row shapes typed. Existing Model/EventRow schemas and
 * Yjs document events are unchanged.
 */
export const CharacterProjectionTable = IndexedDbTable.make({
  name: "character-resource",
  schema: Schema.Struct({
    namespace: Schema.String,
    rowKey: Schema.String,
    payload: CharacterProjectionPayload,
  }),
  keyPath: ["namespace", "rowKey"],
  indexes: { byNamespace: "namespace" },
})

export type CharacterProjectionRow = Schema.Schema.Type<
  typeof CharacterProjectionTable.tableSchema
>

/**
 * The native version this resource materializes into: its own table plus the
 * shared projection control tables. The application composes the physical
 * database from these tables; the domain never imports that composition.
 */
export const CharacterProjectionVersion = Projection.version(
  CharacterProjectionTable,
)

/** Decode before the native handler so malformed payloads stay typed. */
const prepareError = (cause: unknown) =>
  new Projection.ProjectionError({ operation: "prepare", cause })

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

/**
 * The settled character/outfit projection for one character journal. Character
 * presence folds through a `modify` prepared operation so pre-base patches and
 * removals keep their domain meaning; the native handler still resolves
 * per-field conflicts. Outfits use their declared native key,
 * `OutfitRow.keyOf`, as the physical row key. A patch never creates a row.
 *
 * The persistent resource provides its service; handlers and locals only use
 * the apply-first consumption surface. Only structured rows are materialized:
 * Yjs document updates are never scanned by this projection.
 */
export const CharacterProjection = Projection.make({
  version: CharacterProjectionVersion,
  schemaVersion: 1,
  table: CharacterProjectionTable,
  isRelevant: (entry) =>
    entry.event === CharacterRow.tag || entry.event === OutfitRow.tag,
  keyOf: (row) => row.rowKey,
  prepare: ({ storeId, entry, conflicts }) =>
    Effect.gen(function* () {
      const namespace = String(storeId)
      const ops: Array<Projection.ProjectionRowOp<CharacterProjectionRow>> = []
      const decodedConflictsFor = <A>(
        decode: (
          payload: Uint8Array,
        ) => Effect.Effect<A, Projection.ProjectionError>,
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
        }).pipe(Effect.mapError(prepareError))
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
        }).pipe(Effect.mapError(prepareError))
      }
      return ops
    }),
})

/** The journal-derived presence among a namespace's rows, if any. */
export const characterPresenceOf = (
  rows: ReadonlyArray<CharacterProjectionRow>,
): CharacterPresence | undefined => {
  for (const row of rows) {
    if (row.payload._tag === "character") return row.payload.presence
  }
  return undefined
}

/** The outfit rows among a namespace's rows, without their physical tag. */
export const outfitsOf = (
  rows: ReadonlyArray<CharacterProjectionRow>,
): ReadonlyArray<Outfit> =>
  rows.flatMap((row) =>
    row.payload._tag === "outfit"
      ? [
          {
            characterId: row.payload.characterId,
            id: row.payload.id,
            name: row.payload.name,
          },
        ]
      : [],
  )
