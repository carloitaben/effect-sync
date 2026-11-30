import { eq } from "drizzle-orm"
import { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors"
import * as Effect from "effect/Effect"
import { EventLog, EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as SqlSchema from "effect/sql/SqlSchema"
import {
  CharacterCompaction,
  Character,
  CharacterPersistenceError,
  CharacterRow,
} from "../character/Character.ts"
import { ApplicationEvents } from "../EventLog.ts"
import {
  UserPreferenceCompaction,
  UserPreferenceAssignment,
} from "../preferences/Preferences.ts"
import { Database } from "./db/Database.ts"
import { characterProjection } from "./db/schema.ts"

export const mapProjectionError = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<
  A,
  | CharacterPersistenceError
  | Exclude<E, Extract<E, EffectDrizzleQueryError | Schema.SchemaError>>,
  R
> =>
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

/**
 * Server-side projection. EventLogServerUnencrypted runs these inside the same SQL
 * transaction as the event insert, so the projection can never drift from the log.
 */
const Handlers = EventLog.group(ApplicationEvents, (handlers) =>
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
    return (
      handlers
        .handle(
          "CharacterRow.v1",
          EventRow.handler(CharacterRow, {
            set: (row) => mapProjectionError(setProjection(row)),
            patch: (id, fields) =>
              mapProjectionError(patchProjection({ id, fields })),
            remove: (id) => mapProjectionError(removeProjection({ id })),
          }),
        )
        // Yjs updates are stored in the log only; the server does not merge a Y.Doc.
        .handle("CharacterDocumentUpdated.v1", () => Effect.void)
        // The accepted EventLog entry is the durable preference state.
        .handle(
          "UserPreferenceAssignment.v1",
          EventRow.handler(UserPreferenceAssignment, {
            set: () => Effect.void,
            patch: () => Effect.void,
            remove: () => Effect.void,
          }),
        )
    )
  }),
)

export const ServerHandlers = Layer.mergeAll(
  Handlers,
  CharacterCompaction,
  UserPreferenceCompaction,
)
