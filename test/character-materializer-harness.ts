import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogMessage, EventRow } from "effect/eventlog"
import * as Ref from "effect/Ref"
import * as Schema from "effect/Schema"
import type { AppProjectionVersion } from "../src/app/AppDatabase.ts"
import {
  CharacterRow,
  CharacterDocumentUpdated,
  OutfitRow,
  characterIdFromStoreId,
  storeIdFor,
  type Character,
} from "../src/character/Character.ts"
import {
  CharacterProjection,
  CharacterProjectionTable,
  CharacterProjectionVersion,
  type CharacterProjectionRow,
} from "../src/character/CharacterProjection.ts"
import { OutfitId, type Outfit } from "../src/character/Outfit.ts"
import {
  makeProjectionDatabase,
  type AccountProjection,
  type ProjectionAccess,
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
  inspectMeta,
  inspectProgress,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  uniqueDatabase,
  withFallbackLock,
} from "./bookmark-materializer-harness.ts"

const decodeCharacter = Schema.decodeUnknownEffect(
  SchemaBinary.toCodec(CharacterRow.payload),
)
const decodeOutfit = Schema.decodeUnknownEffect(
  SchemaBinary.toCodec(OutfitRow.payload),
)
const encodeCharacter = Schema.encodeSync(
  SchemaBinary.toCodec(CharacterRow.payload),
)
const encodeOutfit = Schema.encodeSync(SchemaBinary.toCodec(OutfitRow.payload))
const encodeDocument = Schema.encodeSync(
  SchemaBinary.toCodec(CharacterDocumentUpdated),
)
const makeOutfitId = Schema.decodeSync(OutfitId)

/**
 * The checked access a character projection asks of the account database.
 * Test-only: production gets it from the persistent replica constructor.
 */
export const characterAccess = (
  owner: AccountProjection<typeof AppProjectionVersion>,
): ProjectionAccess<typeof CharacterProjectionVersion> => ({
  use: (f) => makeProjectionDatabase(owner).use(CharacterProjectionVersion)(f),
})

/** Test-only low-level materializer for one character journal; drives apply/rebuild directly. */
export const characterMaterializer = (options: {
  readonly owner: AccountProjection<typeof AppProjectionVersion>
  readonly journal: EventJournal.EventJournal["Service"]
  readonly characterId: string
}): Effect.Effect<
  ProjectionMaterializer<CharacterProjectionRow>,
  ProjectionBindingError
> =>
  makeProjectionMaterializer({
    owner: characterAccess(options.owner),
    journal: options.journal,
    storeId: storeIdFor(options.characterId),
    binding: {
      parse: characterIdFromStoreId,
      resourceKey: options.characterId,
    },
    controls: ProjectionControls,
    domain: CharacterProjection,
  })

export const character = (overrides: Partial<Character> = {}): Character => ({
  id: "fox",
  name: "Fox",
  species: "fox",
  status: "active",
  isArchived: false,
  ...overrides,
})

export const outfit = (characterId: string, id: string, name = id): Outfit => ({
  characterId,
  id: makeOutfitId(id),
  name,
})

type CharacterWrite = {
  readonly event: typeof CharacterRow.tag
  readonly payload: Schema.Schema.Type<typeof CharacterRow.payload>
}

type OutfitWrite = {
  readonly event: typeof OutfitRow.tag
  readonly payload: Schema.Schema.Type<typeof OutfitRow.payload>
}

export type CharacterJournalWrite = CharacterWrite | OutfitWrite

const encode = (write: CharacterJournalWrite): Uint8Array =>
  write.event === CharacterRow.tag
    ? encodeCharacter(write.payload)
    : encodeOutfit(write.payload)

const primaryKey = (write: CharacterJournalWrite): string =>
  write.event === CharacterRow.tag
    ? CharacterRow.primaryKey(write.payload)
    : OutfitRow.primaryKey(write.payload)

const entry = (write: CharacterJournalWrite) => ({
  event: write.event,
  primaryKey: primaryKey(write),
  payload: encode(write),
})

export const writeLocal = (
  journal: EventJournal.EventJournal["Service"],
  [first, ...rest]: [CharacterJournalWrite, ...Array<CharacterJournalWrite>],
) =>
  journal.writeMany({
    entries: [entry(first), ...rest.map(entry)],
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
  write: CharacterJournalWrite,
) =>
  new EventJournal.RemoteEntry({
    remoteSequence,
    entry: new EventJournal.Entry({
      id: EventJournal.makeEntryIdUnsafe({ msecs }),
      event: write.event,
      primaryKey: primaryKey(write),
      payload: encode(write),
    }),
  })

export const writeDocumentUpdate = (
  journal: EventJournal.EventJournal["Service"],
  characterId: string,
  update: Uint8Array,
) =>
  journal.write({
    event: "CharacterDocumentUpdated.v1",
    primaryKey: characterId,
    payload: encodeDocument({ characterId, update }),
    effect: () => Effect.void,
  })

export const inspectCharacterRows = (database: string, namespace: string) =>
  withSchema(database, (qb) =>
    qb
      .from(CharacterProjectionTable.tableName)
      .select("byNamespace")
      .equals(namespace),
  )

export const setCharacterRow = (
  database: string,
  row: Schema.Schema.Type<typeof CharacterProjectionTable.tableSchema>,
): Effect.Effect<void> =>
  withSchema(database, (qb) =>
    qb.from(CharacterProjectionTable.tableName).upsert(row).pipe(Effect.asVoid),
  )

export type OraclePresence =
  | { readonly _tag: "none" }
  | {
      readonly _tag: "patched"
      readonly fields: Partial<Omit<Character, "id">>
    }
  | { readonly _tag: "base"; readonly row: Character }
  | { readonly _tag: "removed" }

export interface CharacterOracle {
  readonly presence: OraclePresence
  readonly outfits: ReadonlyArray<Outfit>
}

/**
 * Independent in-memory cold replay with the native EventRow handler. It is an
 * oracle for the materializer, not a shared prepare implementation: the folding
 * is written separately from `CharacterProjection`.
 */
export const coldReplay = (
  journal: EventJournal.EventJournal["Service"],
  storeId: EventLogMessage.StoreId,
): Effect.Effect<CharacterOracle> =>
  Effect.gen(function* () {
    const presence = yield* Ref.make<OraclePresence>({ _tag: "none" })
    const outfits = yield* Ref.make<ReadonlyMap<string, Outfit>>(new Map())

    const characterHandler = EventRow.handler(CharacterRow, {
      set: (row) =>
        Ref.set(presence, { _tag: "base", row } satisfies OraclePresence),
      patch: (_id, fields) =>
        Ref.update(presence, (current): OraclePresence => {
          switch (current._tag) {
            case "base":
              return { _tag: "base", row: { ...current.row, ...fields } }
            case "patched":
              return {
                _tag: "patched",
                fields: { ...current.fields, ...fields },
              }
            case "removed":
              return current
            case "none":
              return { _tag: "patched", fields }
          }
        }),
      remove: () =>
        Ref.set(presence, { _tag: "removed" } satisfies OraclePresence),
    })
    const outfitHandler = EventRow.handler(OutfitRow, {
      set: (row) =>
        Ref.update(outfits, (current) =>
          new Map(current).set(
            OutfitRow.keyOf({ characterId: row.characterId, id: row.id }),
            row,
          ),
        ),
      patch: (key, fields) =>
        Ref.update(outfits, (current) => {
          const rowKey = OutfitRow.keyOf(key)
          const row = current.get(rowKey)
          return row === undefined
            ? current
            : new Map(current).set(rowKey, { ...row, ...fields })
        }),
      remove: (key) =>
        Ref.update(outfits, (current) => {
          const rowKey = OutfitRow.keyOf(key)
          if (!current.has(rowKey)) return current
          const next = new Map(current)
          next.delete(rowKey)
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
          if (entry.event !== CharacterRow.tag && entry.event !== OutfitRow.tag)
            return
          const conflicts = conflictsFor(entries, entry)
          if (entry.event === CharacterRow.tag) {
            const payload = yield* decodeCharacter(entry.payload)
            const decoded = yield* Effect.forEach(conflicts, (conflict) =>
              Effect.map(decodeCharacter(conflict.payload), (payload) => ({
                entry: conflict,
                payload,
              })),
            )
            yield* characterHandler({
              storeId,
              entry,
              payload,
              conflicts: decoded,
            })
            return
          }
          const payload = yield* decodeOutfit(entry.payload)
          const decoded = yield* Effect.forEach(conflicts, (conflict) =>
            Effect.map(decodeOutfit(conflict.payload), (payload) => ({
              entry: conflict,
              payload,
            })),
          )
          yield* outfitHandler({ storeId, entry, payload, conflicts: decoded })
        }),
      { discard: true },
    )
    return {
      presence: yield* Ref.get(presence),
      outfits: [...(yield* Ref.get(outfits)).values()],
    }
  }).pipe(Effect.orDie)
