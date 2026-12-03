import { and, eq } from "drizzle-orm"
import { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors"
import * as Effect from "effect/Effect"
import { EventLog, EventRow } from "effect/eventlog"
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
import type { ReplicaServerRegistration } from "../server/ReplicaServer.ts"
import {
  Character,
  CharacterCompaction,
  CharacterDocumentCompaction,
  CharacterEvents,
  CharacterPersistenceError,
  CharacterRow,
  OutfitRow,
} from "./Character.ts"
import { CharacterDescriptor } from "./CharacterDescriptor.ts"
import { Outfit } from "./Outfit.ts"

/** Character ownership and role policy belongs to this feature, not sync transport. */
export const makeCharacterAuthorization = (db: Database["Service"]) => {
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
  })
  const characterExistsQuery = SqlSchema.findAll({
    Request: Schema.Struct({ id: Schema.String }),
    Result: Schema.Struct({ id: Schema.String }),
    execute: ({ id }) =>
      db
        .select({ id: characters.id })
        .from(characters)
        .where(eq(characters.id, id)),
  })
  const runQuery = <A>(
    effect: Effect.Effect<A, EffectDrizzleQueryError | Schema.SchemaError>,
  ) =>
    effect.pipe(
      Effect.catchTags({
        EffectDrizzleQueryError: Effect.die,
        SchemaError: Effect.die,
      }),
    )
  const accessFor = (publicKey: string, characterId: string) =>
    runQuery(accessQuery({ publicKey, characterId })).pipe(
      Effect.map((rows) => rows[0]?.role),
    )
  return {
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
}

export const characterServer = (policy: {
  readonly exists: (id: string) => Effect.Effect<boolean>
  readonly authorizeRead: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean>
  readonly authorizeWrite: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean>
}): ReplicaServerRegistration<typeof CharacterEvents> => ({
  descriptor: CharacterDescriptor,
  validateEntries: (characterId, entries) =>
    Effect.map(
      Effect.forEach(entries, (entry) =>
        CharacterDescriptor.validateEntry(entry, characterId),
      ),
      (valid) => valid.every(Boolean),
    ),
  exists: policy.exists,
  authorizeRead: policy.authorizeRead,
  authorizeWrite: policy.authorizeWrite,
})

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

export const characterServerHandlers = EventLog.group(
  CharacterEvents,
  (handlers) =>
    Effect.gen(function* () {
      const db = yield* Database
      const setProjection = SqlSchema.void({
        Request: Character,
        execute: (row) =>
          db.insert(characterProjection).values(row).onConflictDoUpdate({
            target: characterProjection.id,
            set: row,
          }),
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
          db
            .update(characterProjection)
            .set(fields)
            .where(eq(characterProjection.id, id)),
      })
      const removeProjection = SqlSchema.void({
        Request: Schema.Struct({ id: Schema.String }),
        execute: ({ id }) =>
          db.delete(characterProjection).where(eq(characterProjection.id, id)),
      })
      const setOutfitProjection = SqlSchema.void({
        Request: Outfit,
        execute: (row) =>
          db
            .insert(outfitProjection)
            .values(row)
            .onConflictDoUpdate({
              target: [outfitProjection.characterId, outfitProjection.id],
              set: { name: row.name },
            }),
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
          db
            .update(outfitProjection)
            .set(fields)
            .where(
              and(
                eq(outfitProjection.characterId, characterId),
                eq(outfitProjection.id, id),
              ),
            ),
      })
      const removeOutfitProjection = SqlSchema.void({
        Request: Schema.Struct({
          characterId: Schema.String,
          id: Outfit.fields.id,
        }),
        execute: ({ characterId, id }) =>
          db
            .delete(outfitProjection)
            .where(
              and(
                eq(outfitProjection.characterId, characterId),
                eq(outfitProjection.id, id),
              ),
            ),
      })
      return handlers
        .handle(
          CharacterRow.tag,
          EventRow.handler(CharacterRow, {
            set: (row) => mapProjectionError(setProjection(row)),
            patch: (id, fields) =>
              mapProjectionError(patchProjection({ id, fields })),
            remove: (id) => mapProjectionError(removeProjection({ id })),
          }),
        )
        .handle("CharacterDocumentUpdated.v1", () => Effect.void)
        .handle(
          OutfitRow.tag,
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
    }),
)

export const CharacterServerHandlers = Layer.mergeAll(
  characterServerHandlers,
  CharacterCompaction,
  CharacterDocumentCompaction,
)
