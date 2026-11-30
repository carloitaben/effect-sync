import { and, eq, sql } from "drizzle-orm"
import * as Clock from "effect/Clock"
import * as DateTime from "effect/DateTime"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import {
  EventJournal,
  EventLogMessage,
  EventLogServerUnencrypted,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Result from "effect/Result"
import * as Schema from "effect/Schema"
import * as SqlSchema from "effect/sql/SqlSchema"
import { AccessRole } from "../auth/AccessRole.ts"
import { characterIdFromStoreId } from "../character/Character.ts"
import type { CharacterStoreIdSuffix } from "../character/Character.ts"
import {
  UserPreferenceAssignment,
  userIdFromPreferenceStoreId,
} from "../preferences/Preferences.ts"
import type { PreferenceStoreIdSuffix } from "../preferences/Preferences.ts"
import { Database } from "./db/Database.ts"
import {
  characterAccess,
  characters,
  identities,
  syncRejections,
  users,
} from "./db/schema.ts"

type StoreTarget =
  | { readonly _tag: "Character"; readonly characterId: CharacterStoreIdSuffix }
  | {
      readonly _tag: "UserPreferences"
      readonly userId: PreferenceStoreIdSuffix
    }

const storeTargetFor = (storeId: string): StoreTarget | undefined => {
  const characterId = characterIdFromStoreId(storeId)
  if (characterId !== undefined && characterId.length > 0)
    return { _tag: "Character", characterId }
  const userId = userIdFromPreferenceStoreId(storeId)
  return userId === undefined ? undefined : { _tag: "UserPreferences", userId }
}

/**
 * Identity → user → role on the character behind the store, in one query.
 * Every decision is read from the server DB; nothing in the event payloads (or the
 * client) says who owns what.
 */
const makeAccessFor = (db: Database["Service"]) => {
  const query = SqlSchema.findAll({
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
  return Effect.fn("SyncAuthorization.accessFor")(function* (
    publicKey: string,
    characterId: string,
  ) {
    const [row] = yield* query({ publicKey, characterId })
    return { characterId, userId: row?.userId, role: row?.role ?? undefined }
  })
}

const decodePreferencePayload = Schema.decodeUnknownEffect(
  SchemaBinary.toCodec(UserPreferenceAssignment.payload),
)

const isPreferenceEntry = (entry: EventJournal.Entry) =>
  Effect.map(
    Effect.result(decodePreferencePayload(entry.payload)),
    (result) =>
      Result.isSuccess(result) &&
      result.success._tag === "set" &&
      result.success.row.setting === entry.primaryKey,
  )

export const SyncAuthorizationLayer = Layer.effect(
  EventLogServerUnencrypted.EventLogServerAuthorization,
  Effect.gen(function* () {
    const db = yield* Database
    const accessFor = makeAccessFor(db)
    const userIdFor = SqlSchema.findOneOption({
      Request: Schema.Struct({ publicKey: Schema.String }),
      Result: Schema.Struct({ userId: Schema.String }),
      execute: ({ publicKey }) =>
        db
          .select({ userId: identities.userId })
          .from(identities)
          .where(eq(identities.publicKey, publicKey))
          .limit(1),
    })
    const identityFor = SqlSchema.findOneOption({
      Request: Schema.Struct({ publicKey: Schema.String }),
      Result: Schema.Struct({
        publicKey: Schema.String,
        userId: Schema.String,
        signingPublicKey: Schema.String,
        createdAt: Schema.Date,
      }),
      execute: ({ publicKey }) =>
        db
          .select()
          .from(identities)
          .where(eq(identities.publicKey, publicKey))
          .limit(1),
    })

    const recordRejectionQuery = SqlSchema.void({
      Request: Schema.Struct({
        publicKey: Schema.String,
        storeId: Schema.String,
        userId: Schema.NullOr(Schema.String),
        entryCount: Schema.Int,
        reason: Schema.String,
        now: Schema.Date,
      }),
      execute: ({ now, ...r }) =>
        db
          .insert(syncRejections)
          .values({
            ...r,
            attempts: 1,
            firstAt: now,
            lastAt: now,
          })
          .onConflictDoUpdate({
            target: [syncRejections.publicKey, syncRejections.storeId],
            set: {
              entryCount: r.entryCount,
              reason: r.reason,
              lastAt: now,
              attempts: sql`${syncRejections.attempts} + 1`,
            },
          }),
    })
    const recordRejection = (r: {
      publicKey: string
      storeId: string
      userId: string | undefined
      entryCount: number
      reason: string
    }) => {
      return Effect.gen(function* () {
        const timestamp = yield* Clock.currentTimeMillis
        const now = DateTime.toDateUtc(DateTime.makeUnsafe(timestamp))
        yield* recordRejectionQuery({
          ...r,
          userId: r.userId ?? null,
          now,
        })
        yield* Effect.logWarning("sync write rejected", r)
      })
    }

    // Effect 4.1.5's ports cannot report infrastructure failures as typed errors.
    // Defect only Drizzle query errors here; declared auth/store errors stay typed.
    return EventLogServerUnencrypted.EventLogServerAuthorization.of({
      authorizeIdentity: Effect.fn(function* ({ publicKey, signingPublicKey }) {
        const identity = yield* identityFor({ publicKey }).pipe(
          Effect.catchTags({
            EffectDrizzleQueryError: Effect.die,
            SchemaError: Effect.die,
          }),
        )
        if (
          identity._tag === "None" ||
          signingPublicKey === undefined ||
          Base64.encode(signingPublicKey) !== identity.value.signingPublicKey
        ) {
          return yield* new EventLogServerUnencrypted.EventLogServerAuthError({
            reason: "Unauthorized",
            publicKey,
            message: "Identity not registered",
          })
        }
      }),
      authorizeRead: Effect.fn(function* ({ publicKey, storeId }) {
        const target = storeTargetFor(storeId)
        let allowed = false
        if (target?._tag === "UserPreferences") {
          const user = yield* userIdFor({ publicKey }).pipe(
            Effect.catchTags({
              EffectDrizzleQueryError: Effect.die,
              SchemaError: Effect.die,
            }),
          )
          const userId = user._tag === "Some" ? user.value.userId : undefined
          allowed = userId === target.userId
        } else if (target?._tag === "Character") {
          const access = yield* accessFor(publicKey, target.characterId).pipe(
            Effect.catchTags({
              EffectDrizzleQueryError: Effect.die,
              SchemaError: Effect.die,
            }),
          )
          allowed = access.role !== undefined
        }
        if (!allowed)
          return yield* new EventLogServerUnencrypted.EventLogServerAuthError({
            reason: "Forbidden",
            publicKey,
            storeId,
          })
      }),
      authorizeWrite: Effect.fn(function* ({ publicKey, storeId, entries }) {
        const target = storeTargetFor(storeId)
        let userId: string | undefined
        let reason: string | undefined

        if (target?._tag === "Character") {
          const access = yield* accessFor(publicKey, target.characterId).pipe(
            Effect.catchTags({
              EffectDrizzleQueryError: Effect.die,
              SchemaError: Effect.die,
            }),
          )
          userId = access.userId
          reason =
            access.role !== "owner" && access.role !== "editor"
              ? `user ${userId ?? "?"} has role ${access.role ?? "none"} on ${storeId}`
              : entries.some(
                    (entry) =>
                      (entry.event !== "CharacterRow.v1" &&
                        entry.event !== "CharacterDocumentUpdated.v1") ||
                      entry.primaryKey !== target.characterId,
                  )
                ? `entries are not valid for ${storeId}`
                : undefined
        } else if (target?._tag === "UserPreferences") {
          const user = yield* userIdFor({ publicKey }).pipe(
            Effect.catchTags({
              EffectDrizzleQueryError: Effect.die,
              SchemaError: Effect.die,
            }),
          )
          userId = user._tag === "Some" ? user.value.userId : undefined
          if (userId !== target.userId) {
            reason = `user ${userId ?? "?"} cannot write ${storeId}`
          } else {
            const validEntries = yield* Effect.forEach(entries, (entry) =>
              entry.event === "UserPreferenceAssignment.v1"
                ? isPreferenceEntry(entry)
                : Effect.succeed(false),
            )
            if (validEntries.some((valid) => !valid)) {
              reason = `entries are not valid for ${storeId}`
            }
          }
        } else {
          reason = `unknown store ${storeId}`
        }

        if (reason === undefined) return yield* Effect.void
        yield* recordRejection({
          publicKey,
          storeId,
          userId,
          entryCount: entries.length,
          reason,
        }).pipe(
          Effect.catchTags({
            EffectDrizzleQueryError: Effect.die,
            SchemaError: Effect.die,
          }),
        )
        return yield* new EventLogServerUnencrypted.EventLogServerAuthError({
          reason: "Unauthorized",
          publicKey,
          storeId,
          message: reason,
        })
      }),
    })
  }),
)

/** Only stores of existing characters and users resolve. */
export const StoreMappingLayer = Layer.effect(
  EventLogServerUnencrypted.StoreMapping,
  Effect.gen(function* () {
    const db = yield* Database
    const storeExists = SqlSchema.findAll({
      Request: Schema.Struct({
        kind: Schema.Literals(["character", "user"]),
        id: Schema.String,
      }),
      Result: Schema.Struct({ id: Schema.String }),
      execute: ({ kind, id }) =>
        kind === "character"
          ? db
              .select({ id: characters.id })
              .from(characters)
              .where(eq(characters.id, id))
          : db.select({ id: users.id }).from(users).where(eq(users.id, id)),
    })
    const exists = (storeId: string) => {
      const target = storeTargetFor(storeId)
      if (target === undefined) return Effect.succeed(false)
      const query =
        target._tag === "Character"
          ? storeExists({ kind: "character", id: target.characterId }).pipe(
              Effect.map((rows) => rows.length > 0),
            )
          : storeExists({ kind: "user", id: target.userId }).pipe(
              Effect.map((rows) => rows.length > 0),
            )
      return query.pipe(
        Effect.catchTags({
          EffectDrizzleQueryError: Effect.die,
          SchemaError: Effect.die,
        }),
      )
    }
    // StoreMapping errors become Unauthorized on writes in Effect 4.1.5, so only
    // NotFound remains typed; do not relabel a database failure as PersistenceFailure.
    return EventLogServerUnencrypted.StoreMapping.of({
      resolve: ({ publicKey, storeId }) =>
        Effect.flatMap(exists(storeId), (ok) =>
          ok
            ? Effect.succeed(EventLogMessage.StoreId.make(storeId))
            : Effect.fail(
                new EventLogServerUnencrypted.EventLogServerStoreError({
                  reason: "NotFound",
                  publicKey,
                  storeId,
                }),
              ),
        ),
      hasStore: ({ storeId }) => exists(storeId),
    })
  }),
)
