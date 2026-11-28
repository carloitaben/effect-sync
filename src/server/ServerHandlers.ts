import { eq } from "drizzle-orm"
import { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors"
import * as Effect from "effect/Effect"
import { EventLog, EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import {
  CharacterCompaction,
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
  CharacterPersistenceError | Exclude<E, Extract<E, EffectDrizzleQueryError>>,
  R
> =>
  Effect.catchIf(
    effect,
    (error): error is Extract<E, EffectDrizzleQueryError> =>
      error instanceof EffectDrizzleQueryError,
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
    return (
      handlers
        .handle(
          "CharacterRow.v1",
          EventRow.handler(CharacterRow, {
            set: (row) =>
              mapProjectionError(
                db.insert(characterProjection).values(row).onConflictDoUpdate({
                  target: characterProjection.id,
                  set: row,
                }),
              ),
            patch: (id, fields) =>
              mapProjectionError(
                db
                  .update(characterProjection)
                  .set(fields)
                  .where(eq(characterProjection.id, id)),
              ),
            remove: (id) =>
              mapProjectionError(
                db
                  .delete(characterProjection)
                  .where(eq(characterProjection.id, id)),
              ),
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
