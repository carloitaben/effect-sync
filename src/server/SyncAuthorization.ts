import { eq, sql } from "drizzle-orm"
import { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors"
import * as Clock from "effect/Clock"
import * as DateTime from "effect/DateTime"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import { EventLogMessage, EventLogServerUnencrypted } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as SqlSchema from "effect/sql/SqlSchema"
import type { ReplicaEntry } from "../replication/ReplicaDescriptor.ts"
import { Database } from "./db/Database.ts"
import { identities, syncRejections } from "./db/schema.ts"

const userIdFor = SqlSchema.findOneOption({
  Request: Schema.Struct({ publicKey: Schema.String }),
  Result: Schema.Struct({ userId: Schema.String }),
  execute: ({ publicKey }) =>
    Database.use((db) =>
      db
        .select({ userId: identities.userId })
        .from(identities)
        .where(eq(identities.publicKey, publicKey))
        .limit(1),
    ),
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
    Database.use((db) =>
      db
        .select()
        .from(identities)
        .where(eq(identities.publicKey, publicKey))
        .limit(1),
    ),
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
    Database.use((db) =>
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
    ),
})

export const makeSyncAuthorization = <E, R>(policy: {
  readonly authorizeRead: (
    publicKey: string,
    storeId: string,
  ) => Effect.Effect<boolean, E>
  readonly authorizeWrite: (
    publicKey: string,
    storeId: string,
    entries: ReadonlyArray<ReplicaEntry>,
  ) => Effect.Effect<boolean, E, R>
}) => {
  const runQuery = <A, QueryR>(
    effect: Effect.Effect<
      A,
      EffectDrizzleQueryError | Schema.SchemaError,
      QueryR
    >,
  ) =>
    effect.pipe(
      Effect.catchTags({
        EffectDrizzleQueryError: Effect.die,
        SchemaError: Effect.die,
      }),
    )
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

  // Effect 4.1.5's authorization port cannot report infrastructure failures.
  // Preserve policy failures until this boundary rather than reporting them as denials.
  type Authorization =
    EventLogServerUnencrypted.EventLogServerAuthorization["Service"]
  return {
    authorizeAccess: Effect.fn(function* ({
      publicKey,
      signingPublicKey,
    }: Parameters<Authorization["authorizeIdentity"]>[0]) {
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
    authorizeRead: Effect.fn(function* ({
      publicKey,
      storeId,
    }: Parameters<Authorization["authorizeRead"]>[0]) {
      const allowed = yield* policy
        .authorizeRead(publicKey, storeId)
        .pipe(Effect.orDie)
      if (!allowed)
        return yield* new EventLogServerUnencrypted.EventLogServerAuthError({
          reason: "Forbidden",
          publicKey,
          storeId,
        })
    }),
    authorizeMutation: Effect.fn(function* ({
      publicKey,
      storeId,
      entries,
    }: Parameters<Authorization["authorizeWrite"]>[0]) {
      const user = yield* runQuery(userIdFor({ publicKey }))
      const userId = user._tag === "Some" ? user.value.userId : undefined
      const allowed = yield* policy
        .authorizeWrite(publicKey, storeId, entries)
        .pipe(Effect.orDie)
      const reason = allowed
        ? undefined
        : `user ${userId ?? "?"} cannot write valid events to ${storeId}`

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
  }
}

/** Only stores of existing characters and users resolve. */
export const makeStoreMappingLayer = <E>(
  exists: (storeId: string) => Effect.Effect<boolean, E>,
) =>
  Layer.succeed(
    EventLogServerUnencrypted.StoreMapping,
    EventLogServerUnencrypted.StoreMapping.of({
      resolve: ({ publicKey, storeId }) =>
        Effect.flatMap(
          exists(storeId).pipe(
            Effect.tapError((cause) =>
              Effect.logError("Store lookup failed", cause),
            ),
            Effect.mapError(
              () =>
                new EventLogServerUnencrypted.EventLogServerStoreError({
                  reason: "PersistenceFailure",
                  publicKey,
                  storeId,
                }),
            ),
          ),
          (ok) =>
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
      hasStore: ({ publicKey, storeId }) =>
        exists(storeId).pipe(
          Effect.tapError((cause) =>
            Effect.logError("Store lookup failed", cause),
          ),
          Effect.mapError(
            () =>
              new EventLogServerUnencrypted.EventLogServerStoreError({
                reason: "PersistenceFailure",
                publicKey,
                storeId,
              }),
          ),
        ),
    }),
  )
