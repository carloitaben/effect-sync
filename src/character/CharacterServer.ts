import { and, eq } from "drizzle-orm"
import { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as SqlSchema from "effect/sql/SqlSchema"
import { AccessRole } from "../auth/AccessRole.ts"
import { Database } from "../server/db/Database.ts"
import {
  characterAccess,
  characterProjection,
  characters,
  identities,
  outfitProjection,
} from "../server/db/schema.ts"
import {
  Character,
  CharacterPersistenceError,
  CharacterRow,
  OutfitRow,
  UpdateCharacterDocument,
  WriteCharacter,
  WriteOutfit,
} from "./Character.ts"
import { Outfit } from "./Outfit.ts"

const accessQuery = SqlSchema.findAll({
  Request: Schema.Struct({
    publicKey: Schema.String,
    characterId: Schema.String,
  }),
  Result: Schema.Struct({
    userId: Schema.String,
    role: Schema.NullOr(AccessRole),
  }),
  execute: ({ publicKey, characterId }) =>
    Database.use((db) =>
      db
        .select({ userId: identities.userId, role: characterAccess.role })
        .from(identities)
        .leftJoin(
          characterAccess,
          and(
            eq(characterAccess.userId, identities.userId),
            eq(characterAccess.characterId, characterId),
          ),
        )
        .where(eq(identities.publicKey, publicKey))
        .limit(1),
    ),
})

const characterExistsQuery = SqlSchema.findAll({
  Request: Schema.Struct({ id: Schema.String }),
  Result: Schema.Struct({ id: Schema.String }),
  execute: ({ id }) =>
    Database.use((db) =>
      db
        .select({ id: characters.id })
        .from(characters)
        .where(eq(characters.id, id)),
    ),
})

const runQuery = <A, R>(
  effect: Effect.Effect<A, EffectDrizzleQueryError | Schema.SchemaError, R>,
) =>
  effect.pipe(
    Effect.catchTags({
      EffectDrizzleQueryError: () =>
        Effect.fail(
          new CharacterPersistenceError({
            message: "Character persistence failed",
          }),
        ),
      SchemaError: () =>
        Effect.fail(
          new CharacterPersistenceError({
            message: "Character persistence failed",
          }),
        ),
    }),
  )

const accessFor = (publicKey: string, characterId: string) =>
  runQuery(accessQuery({ publicKey, characterId })).pipe(
    Effect.map((rows) => rows[0]?.role),
  )

/** Character ownership and role policy belongs to this feature, not sync transport. */
export const characterAuthorization = {
  exists: (id: string) =>
    runQuery(characterExistsQuery({ id })).pipe(
      Effect.map((rows) => rows.length > 0),
    ),
  authorizeRead: (publicKey: string, characterId: string) =>
    Effect.map(accessFor(publicKey, characterId), (role) => role != null),
  authorizeWrite: (publicKey: string, characterId: string) =>
    Effect.map(
      accessFor(publicKey, characterId),
      (role) => role === "owner" || role === "editor",
    ),
}

export const mapProjectionError = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.catchIf(
    effect,
    (
      error,
    ): error is Extract<E, EffectDrizzleQueryError | Schema.SchemaError> =>
      error instanceof EffectDrizzleQueryError ||
      error instanceof Schema.SchemaError,
    () =>
      Effect.fail(
        new CharacterPersistenceError({
          message: "Character persistence failed",
        }),
      ),
  ).pipe(
    Effect.tapError(() =>
      Effect.logError("ServerHandlers character projection failed"),
    ),
  )

const setProjection = SqlSchema.void({
  Request: Character,
  execute: (row) =>
    Database.use((db) =>
      db.insert(characterProjection).values(row).onConflictDoUpdate({
        target: characterProjection.id,
        set: row,
      }),
    ),
})

const patchProjection = SqlSchema.void({
  Request: Schema.Struct({
    id: Schema.String,
    fields: Schema.Struct({
      name: Schema.optionalKey(Character.fields.name),
      species: Schema.optionalKey(Character.fields.species),
      status: Schema.optionalKey(Character.fields.status),
      isArchived: Schema.optionalKey(Character.fields.isArchived),
    }),
  }),
  execute: ({ id, fields }) =>
    Database.use((db) =>
      db
        .update(characterProjection)
        .set(fields)
        .where(eq(characterProjection.id, id)),
    ),
})

const removeProjection = SqlSchema.void({
  Request: Schema.Struct({ id: Schema.String }),
  execute: ({ id }) =>
    Database.use((db) =>
      db.delete(characterProjection).where(eq(characterProjection.id, id)),
    ),
})

const writeCharacter = WriteCharacter.toLayer(
  EventRow.handler(CharacterRow, {
    set: (row) => mapProjectionError(setProjection(row)),
    patch: (id, fields) => mapProjectionError(patchProjection({ id, fields })),
    remove: (id) => mapProjectionError(removeProjection({ id })),
  }),
)

const setOutfitProjection = SqlSchema.void({
  Request: Outfit,
  execute: (row) =>
    Database.use((db) =>
      db
        .insert(outfitProjection)
        .values(row)
        .onConflictDoUpdate({
          target: [outfitProjection.characterId, outfitProjection.id],
          set: { name: row.name },
        }),
    ),
})

const patchOutfitProjection = SqlSchema.void({
  Request: Schema.Struct({
    characterId: Schema.String,
    id: Outfit.fields.id,
    fields: Schema.Struct({
      name: Schema.optionalKey(Outfit.fields.name),
    }),
  }),
  execute: ({ characterId, id, fields }) =>
    Database.use((db) =>
      db
        .update(outfitProjection)
        .set(fields)
        .where(
          and(
            eq(outfitProjection.characterId, characterId),
            eq(outfitProjection.id, id),
          ),
        ),
    ),
})

const removeOutfitProjection = SqlSchema.void({
  Request: Schema.Struct({
    characterId: Schema.String,
    id: Outfit.fields.id,
  }),
  execute: ({ characterId, id }) =>
    Database.use((db) =>
      db
        .delete(outfitProjection)
        .where(
          and(
            eq(outfitProjection.characterId, characterId),
            eq(outfitProjection.id, id),
          ),
        ),
    ),
})

const writeOutfit = WriteOutfit.toLayer(
  EventRow.handler(OutfitRow, {
    set: (row) => mapProjectionError(setOutfitProjection(row)),
    patch: (key, fields) =>
      mapProjectionError(
        patchOutfitProjection({
          characterId: key.characterId,
          id: key.id,
          fields,
        }),
      ),
    remove: (key) =>
      mapProjectionError(
        removeOutfitProjection({
          characterId: key.characterId,
          id: key.id,
        }),
      ),
  }),
)

export const CharacterServerHandlers = Layer.mergeAll(
  writeCharacter,
  writeOutfit,
  UpdateCharacterDocument.toLayer(() => Effect.void),
)
