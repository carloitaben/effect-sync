import { eq } from "drizzle-orm"
import { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as SqlSchema from "effect/sql/SqlSchema"
import { BookmarkCompaction } from "../bookmarks/Bookmarks.ts"
import {
  CharacterCompaction,
  CharacterDocumentCompaction,
} from "../character/Character.ts"
import { characterAuthorization } from "../character/CharacterServer.ts"
import { UserPreferenceCompaction } from "../preferences/Preferences.ts"
import {
  ApplicationDefinition,
  ApplicationReplicaContracts,
  checkResourceEventContracts,
} from "../replication/ApplicationReplicaContract.ts"
import * as ServerStore from "../replication/ServerStore.ts"
import * as SyncServer from "../replication/SyncServer.ts"
import { Database } from "./db/Database.ts"
import { identities, users } from "./db/schema.ts"
import { makeResourcePolicy } from "./ResourcePolicy.ts"
import { ServerHandlers } from "./ServerHandlers.ts"
import {
  makeStoreMappingLayer,
  makeSyncAuthorization,
} from "./SyncAuthorization.ts"

const compaction = Layer.mergeAll(
  CharacterCompaction,
  CharacterDocumentCompaction,
  UserPreferenceCompaction,
  BookmarkCompaction,
)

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

const userExists = SqlSchema.findAll({
  Request: Schema.Struct({ id: Schema.String }),
  Result: Schema.Struct({ id: Schema.String }),
  execute: ({ id }) =>
    Database.use((db) =>
      db.select({ id: users.id }).from(users).where(eq(users.id, id)),
    ),
})

const runQuery = <A, R>(
  effect: Effect.Effect<A, EffectDrizzleQueryError | Schema.SchemaError, R>,
) =>
  effect.pipe(
    Effect.catchTags({
      EffectDrizzleQueryError: Effect.die,
      SchemaError: Effect.die,
    }),
  )

const authorizeAccount = (publicKey: string, id: string) =>
  runQuery(userIdFor({ publicKey })).pipe(
    Effect.map((user) => user._tag === "Some" && user.value.userId === id),
  )

// Account ownership only: never query a bookmark's target character.
const accountPolicy = {
  exists: (id: string) =>
    runQuery(userExists({ id })).pipe(Effect.map((rows) => rows.length > 0)),
  authorizeRead: authorizeAccount,
  authorizeWrite: authorizeAccount,
}

const configuration = Effect.gen(function* () {
  yield* checkResourceEventContracts(ApplicationReplicaContracts)
  const db = yield* Database
  // The resource router accepts policies with their services already supplied.
  const bindDatabase =
    <Args extends ReadonlyArray<unknown>>(
      check: (...args: Args) => Effect.Effect<boolean, never, Database>,
    ) =>
    (...args: Args) =>
      Effect.provideService(check(...args), Database, db)
  const bindPolicy = (policy: typeof characterAuthorization) => ({
    exists: bindDatabase(policy.exists),
    authorizeRead: bindDatabase(policy.authorizeRead),
    authorizeWrite: bindDatabase(policy.authorizeWrite),
  })
  const account = bindPolicy(accountPolicy)
  const policy = makeResourcePolicy(ApplicationReplicaContracts, {
    character: bindPolicy(characterAuthorization),
    preferences: account,
    bookmarks: account,
  })
  return {
    options: {
      definition: ApplicationDefinition,
      ...makeSyncAuthorization(policy),
      compaction,
    },
    storeMapping: makeStoreMappingLayer(policy.exists),
  }
})

export const layer = Layer.unwrap(
  Effect.map(configuration, ({ options, storeMapping }) =>
    SyncServer.layer(options).pipe(Layer.provide(storeMapping)),
  ),
).pipe(Layer.provide(ServerHandlers))

/** The same stores, native handlers and policies for direct writes or in-process RPC. */
export const layerStore = Layer.unwrap(
  Effect.map(configuration, ({ options, storeMapping }) =>
    Layer.merge(ServerStore.layer(options), storeMapping),
  ),
).pipe(Layer.provide(ServerHandlers))
