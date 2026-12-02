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
import { Database } from "./db/Database.ts"
import { identities, syncRejections } from "./db/schema.ts"
import type { ReplicaServerApi } from "./ReplicaServer.ts"

export const makeSyncAuthorizationLayer = <
  Requirements,
  RegistryError,
  RegistryRequirements,
>(
  replicaServerEffect: Effect.Effect<
    ReplicaServerApi<Requirements>,
    RegistryError,
    RegistryRequirements
  >,
) =>
  Layer.effect(
    EventLogServerUnencrypted.EventLogServerAuthorization,
    Effect.gen(function* () {
      const replicaServer = yield* replicaServerEffect
      const implementationContext = yield* Effect.context<Requirements>()
      const db = yield* Database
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

      const runQuery = <A>(
        effect: Effect.Effect<A, EffectDrizzleQueryError | Schema.SchemaError>,
      ) =>
        effect.pipe(
          Effect.catchTags({
            EffectDrizzleQueryError: Effect.die,
            SchemaError: Effect.die,
          }),
        )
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
        authorizeIdentity: Effect.fn(function* ({
          publicKey,
          signingPublicKey,
        }) {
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
            return yield* new EventLogServerUnencrypted.EventLogServerAuthError(
              {
                reason: "Unauthorized",
                publicKey,
                message: "Identity not registered",
              },
            )
          }
        }),
        authorizeRead: Effect.fn(function* ({ publicKey, storeId }) {
          const allowed = yield* replicaServer.authorizeRead(publicKey, storeId)
          if (!allowed)
            return yield* new EventLogServerUnencrypted.EventLogServerAuthError(
              {
                reason: "Forbidden",
                publicKey,
                storeId,
              },
            )
        }),
        authorizeWrite: Effect.fn(function* ({ publicKey, storeId, entries }) {
          const user = yield* runQuery(userIdFor({ publicKey }))
          const userId = user._tag === "Some" ? user.value.userId : undefined
          const allowed = yield* replicaServer
            .authorizeWrite(publicKey, storeId, entries)
            .pipe(Effect.provideContext(implementationContext))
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
      })
    }),
  )

/** Only stores of existing characters and users resolve. */
export const makeStoreMappingLayer = <
  Requirements,
  RegistryError,
  RegistryRequirements,
>(
  replicaServerEffect: Effect.Effect<
    ReplicaServerApi<Requirements>,
    RegistryError,
    RegistryRequirements
  >,
) =>
  Layer.effect(
    EventLogServerUnencrypted.StoreMapping,
    Effect.gen(function* () {
      const replicaServer = yield* replicaServerEffect
      const exists = (storeId: string) => replicaServer.exists(storeId)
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
