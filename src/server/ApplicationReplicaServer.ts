import { eq } from "drizzle-orm"
import { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors"
import * as Effect from "effect/Effect"
import { EventGroup } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as SqlSchema from "effect/sql/SqlSchema"
import {
  BookmarksServerHandlers,
  bookmarksServer,
} from "../bookmarks/BookmarksServer.ts"
import {
  CharacterServerHandlers,
  characterServer,
} from "../character/CharacterServer.ts"
import { makeCharacterAuthorization } from "../character/CharacterServer.ts"
import { ApplicationEvents } from "../EventLog.ts"
import {
  PreferencesServerHandlers,
  preferencesServer,
} from "../preferences/PreferencesServer.ts"
import { ApplicationReplicaContracts } from "../replication/ApplicationReplicaContract.ts"
import type { ReplicaDescriptor } from "../replication/ReplicaDescriptor.ts"
import { Database } from "./db/Database.ts"
import { identities, users } from "./db/schema.ts"
import { makeReplicaServerWithRequirements } from "./ReplicaServer.ts"
import type { ReplicaServerRegistration } from "./ReplicaServer.ts"

/** Schema services required by every server-side payload in the wire contract. */
export type ApplicationServerServices = EventGroup.ServicesServer<
  typeof ApplicationEvents
>

const serverHandlersFor = <Group extends EventGroup.AnyWithProps, E, R>(
  _contract: ReplicaDescriptor<Group>,
  handlers: Layer.Layer<EventGroup.ToService<Group>, E, R>,
) => handlers

/**
 * One server-owned inventory drives both request authorization and the native
 * EventLog handler/compaction layer. Wire descriptors remain client-safe.
 */
const applicationReplicas = {
  character: {
    handlers: serverHandlersFor(
      ApplicationReplicaContracts.character,
      CharacterServerHandlers,
    ),
    register: (policy: ApplicationReplicaPolicy) =>
      characterServer({
        exists: policy.characterExists,
        authorizeRead: policy.authorizeCharacterRead,
        authorizeWrite: policy.authorizeCharacterWrite,
      }) satisfies ReplicaServerRegistration<
        typeof ApplicationReplicaContracts.character.events
      >,
  },
  preferences: {
    handlers: serverHandlersFor(
      ApplicationReplicaContracts.preferences,
      PreferencesServerHandlers,
    ),
    register: (policy: ApplicationReplicaPolicy) =>
      preferencesServer({
        exists: policy.accountExists,
        authorizeRead: policy.authorizeAccount,
        authorizeWrite: policy.authorizeAccount,
      }) satisfies ReplicaServerRegistration<
        typeof ApplicationReplicaContracts.preferences.events
      >,
  },
  bookmarks: {
    handlers: serverHandlersFor(
      ApplicationReplicaContracts.bookmarks,
      BookmarksServerHandlers,
    ),
    register: (policy: ApplicationReplicaPolicy) =>
      bookmarksServer({
        exists: policy.accountExists,
        authorizeAccount: policy.authorizeAccount,
      }) satisfies ReplicaServerRegistration<
        typeof ApplicationReplicaContracts.bookmarks.events
      >,
  },
} satisfies Record<keyof typeof ApplicationReplicaContracts, object>

type ApplicationHandlerLayer =
  (typeof applicationReplicas)[keyof typeof applicationReplicas]["handlers"]
// Object.values widens the checked implementation map to an array; retain its
// precise union for Layer.mergeAll's variadic output/error/requirement inference.
const applicationHandlerLayers = Object.values(applicationReplicas).map(
  (replica) => replica.handlers,
) as [ApplicationHandlerLayer, ...ApplicationHandlerLayer[]]

export const ApplicationReplicaServerHandlers = Layer.mergeAll(
  ...applicationHandlerLayers,
)

/**
 * Explicit decoder/service implementation layer. It is empty while all schemas
 * are service-free; adding a serviceful wire schema makes this declaration fail
 * until its service implementation is provided here.
 */
export const ApplicationReplicaImplementationLayer: Layer.Layer<ApplicationServerServices> =
  Layer.empty

interface ApplicationReplicaPolicy {
  readonly characterExists: (id: string) => Effect.Effect<boolean>
  readonly accountExists: (id: string) => Effect.Effect<boolean>
  readonly authorizeCharacterRead: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean>
  readonly authorizeCharacterWrite: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean>
  readonly authorizeAccount: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean>
}

export const makeApplicationReplicaServer = (
  policy: ApplicationReplicaPolicy,
) =>
  makeReplicaServerWithRequirements<ApplicationServerServices>()(
    Object.values(applicationReplicas).map((replica) =>
      replica.register(policy),
    ),
  )

/** Application root policy composition; generic sync transport receives only the registry. */
export const makeApplicationReplicaServerForDatabase = (
  db: Database["Service"],
) => {
  const characterAuthorization = makeCharacterAuthorization(db)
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
  const userExists = SqlSchema.findAll({
    Request: Schema.Struct({ id: Schema.String }),
    Result: Schema.Struct({ id: Schema.String }),
    execute: ({ id }) =>
      db.select({ id: users.id }).from(users).where(eq(users.id, id)),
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
  return makeApplicationReplicaServer({
    characterExists: characterAuthorization.exists,
    authorizeCharacterRead: characterAuthorization.authorizeRead,
    authorizeCharacterWrite: characterAuthorization.authorizeWrite,
    accountExists: (id) =>
      runQuery(userExists({ id })).pipe(Effect.map((rows) => rows.length > 0)),
    authorizeAccount: (publicKey, id) =>
      runQuery(userIdFor({ publicKey })).pipe(
        Effect.map((user) => user._tag === "Some" && user.value.userId === id),
      ),
  })
}
