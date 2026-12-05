import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { migrate } from "drizzle-orm/effect-sqlite-node/migrator"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import {
  EventJournal,
  EventLog,
  EventLogMessage,
  EventLogRemote,
  EventLogServerUnencrypted,
  EventLogSessionAuth,
} from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import { RpcTest } from "effect/rpc"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as Auth from "../src/auth/Auth.ts"
import {
  CharacterRow,
  OutfitRow,
  ListOutfits,
  ReadCharacter,
  ReadCharacterInitialized,
  ReadOutfit,
  storeIdFor,
  WriteCharacter,
  WriteOutfit,
  type Character,
} from "../src/character/Character.ts"
import type { Outfit } from "../src/character/Outfit.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import { replicaAddressForDatabase } from "../src/replication/ReplicaPlatform.ts"
import { layerStore } from "../src/server/ApplicationReplicaServer.ts"
import * as Database from "../src/server/db/Database.ts"
import { identities } from "../src/server/db/schema.ts"
import { runSeed } from "../src/server/seed.ts"
import { EventLogStorage } from "../src/server/Server.ts"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"
import { testReplicaLease } from "./replicaLease.ts"

export const tempDbFile = () =>
  join(mkdtempSync(join(tmpdir(), "sync-spike-")), "server.db")

const testIdentityCreatedAt = new Date(0)

class ReplicaSetupError extends Schema.TaggedError<
  ReplicaSetupError,
  { readonly brand: unique symbol }
>()("ReplicaSetupError", { cause: Schema.Defect() }) {}

export const testAuthConfig: Auth.AuthConfig = {
  secret: "test-only-not-a-production-secret-0123456789abcdef0123456789abcdef",
  baseURL: "http://localhost:3001",
  trustedOrigins: ["http://localhost:3000"],
}

/** Migrate with drizzle's Effect migrator, then seed through EventLog (like `pnpm db:reset`). */
export const prepareDatabase = (filename: string) =>
  Effect.gen(function* () {
    yield* Effect.gen(function* () {
      const db = yield* Database.Database
      yield* migrate(db, { migrationsFolder: "drizzle" })
    }).pipe(Effect.provide(Database.layerFile(filename)))
    yield* runSeed(filename, testAuthConfig)
  })

/**
 * The real server (authorization, SQL storage, same-transaction projections) without
 * HTTP. `close` + `start` on the same file simulates a server restart.
 */
export const startServer = (filename: string) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const shared = yield* Layer.buildWithScope(
      layerStore.pipe(
        Layer.provideMerge(EventLogStorage),
        Layer.provideMerge(Database.layerFile(filename)),
      ),
      scope,
    )
    const db = Context.get(shared, Database.Database)
    const authorization = Context.get(
      shared,
      EventLogServerUnencrypted.EventLogServerAuthorization,
    )
    const storeMapping = Context.get(
      shared,
      EventLogServerUnencrypted.StoreMapping,
    )

    /** One in-memory "connection": its own RPC server, so per-connection auth state is isolated. */
    const connectionLayer = Layer.effect(
      EventLogRemote.EventLogRemoteClient,
      // EventLogRemoteClient also declares optional compaction RPCs this group doesn't have.
      RpcTest.makeClient(
        EventLogMessage.EventLogRemoteRpcs,
      ) as unknown as Effect.Effect<
        EventLogRemote.EventLogRemoteClient["Service"],
        never,
        Scope.Scope
      >,
    ).pipe(
      Layer.provide(EventLogServerUnencrypted.layerRpcHandlers),
      Layer.provide(Layer.succeedContext(shared)),
    )

    return {
      filename,
      db,
      authorization,
      storeMapping,
      connectionLayer,
      registerIdentity: (
        userId: string,
        identity: EventLog.Identity["Service"],
      ) =>
        Effect.gen(function* () {
          const signingKey =
            yield* EventLogSessionAuth.deriveSigningPublicKey(identity)
          const signingPublicKey = Base64.encode(signingKey)
          yield* db
            .insert(identities)
            .values({
              publicKey: identity.publicKey,
              userId,
              signingPublicKey,
              createdAt: testIdentityCreatedAt,
            })
            .onConflictDoNothing()
        }),
      close: Scope.close(scope, Exit.void),
    }
  })

export type TestServer = Effect.Success<ReturnType<typeof startServer>>

const memoryStorage = () => {
  const map = new Map<string, string>()
  const storage = KeyValueStore.makeStringOnly({
    get: (key) => Effect.sync(() => map.get(key)),
    set: (key, value) => Effect.sync(() => void map.set(key, value)),
    remove: (key) => Effect.sync(() => void map.delete(key)),
    clear: Effect.sync(() => map.clear()),
    size: Effect.sync(() => map.size),
    keys: Effect.sync(() => [...map.keys()]),
  })
  return Layer.succeed(KeyValueStore.KeyValueStore, storage)
}

/**
 * A device: durable journal + storage that survive replica restarts ("reloads").
 * The server it talks to can be swapped (server restart).
 */
export const makeDevice = (server: { current: TestServer }) =>
  Effect.gen(function* () {
    const journal = yield* EventJournal.makeMemory
    const persistent = memoryStorage()
    const session = memoryStorage()
    const identityLocks = new Map<string, Semaphore.Semaphore>()
    const platform: CharacterReplica.ReplicaPlatform = {
      resolveAddress: replicaAddressForDatabase,
      acquireReplicaLease: (database) =>
        Effect.succeed(testReplicaLease(database)),
      recoveryHints: Stream.empty,
      withIdentityLock: (account, effect) => {
        let lock = identityLocks.get(account)
        if (lock === undefined) {
          lock = Semaphore.makeUnsafe(1)
          identityLocks.set(account, lock)
        }
        return lock.withPermit(effect)
      },
      journal: () => Layer.succeed(EventJournal.EventJournal, journal),
      remote: (hooks) =>
        Layer.effect(
          EventLogRemote.EventLogRemote,
          EventLogRemote.makeUnencrypted.pipe(
            Effect.tap(() => hooks.onConnect),
          ),
        ).pipe(
          Layer.provide(
            Layer.unwrap(Effect.sync(() => server.current.connectionLayer)),
          ),
        ),
      registerIdentity: (userId, identity) =>
        Effect.suspend(() => server.current.registerIdentity(userId, identity)),
      persistent,
      session,
    }
    return { platform }
  })

/** Opens a replica in its own scope; `close` is a reload/tab close. */
export const openReplica = (
  config: CharacterReplica.ReplicaConfig,
  platform: CharacterReplica.ReplicaPlatform,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const journal = yield* Deferred.make<EventJournal.EventJournal["Service"]>()
    const account = Layer.succeed(BrowserReplica.Owner, {
      userId: config.userId,
      platform: {
        ...platform,
        journal: (lease) =>
          Layer.effect(
            EventJournal.EventJournal,
            Effect.tap(EventJournal.EventJournal, (native) =>
              Deferred.succeed(journal, native),
            ),
            // Pinned EventLog's layer exposes unknown; openReplica maps that failure with its cause intact.
            // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native journal E maps to ReplicaSetupError
          ).pipe(Layer.provide(platform.journal(lease))),
      },
    })
    // The pinned EventLog layer exposes unknown; preserve it in the tagged setup error.
    // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native layer E is unknown; mapped to ReplicaSetupError below
    const context = yield* Layer.buildWithScope(
      CharacterReplica.layer(
        CharacterReplica.owner(account, config.characterId),
        config.characterId,
      ),
      scope,
    ).pipe(Effect.mapError((cause) => new ReplicaSetupError({ cause })))
    const space = yield* Context.get(context, BrowserReplica.Service).space(
      storeIdFor(config.characterId),
    )
    const controls = Context.get(context, BrowserReplica.Controls)
    const local = Context.get(context, CharacterReplica.Local)
    const outfits = {
      get: (id: Outfit["id"]) =>
        space.query(ReadOutfit, { characterId: config.characterId, id }),
      all: space.query(ListOutfits, undefined),
    }
    return {
      ...controls,
      ...local,
      context,
      character: space.query(ReadCharacter, undefined),
      characterInitialized: space.query(ReadCharacterInitialized, undefined),
      outfit: outfits,
      outfits,
      entries: Effect.flatMap(
        Deferred.await(journal),
        (native) => native.entries,
      ),
      patch: (fields: Partial<Character>) =>
        space.mutate(
          WriteCharacter,
          CharacterRow.patch(config.characterId, fields).payload,
        ),
      setOutfit: (outfit: Outfit) =>
        space.mutate(WriteOutfit, OutfitRow.set(outfit).payload),
      patchOutfit: (id: Outfit["id"], fields: Partial<Outfit>) =>
        space.mutate(
          WriteOutfit,
          OutfitRow.patch({ characterId: config.characterId, id }, fields)
            .payload,
        ),
      removeOutfit: (id: Outfit["id"]) =>
        space.mutate(
          WriteOutfit,
          OutfitRow.remove({ characterId: config.characterId, id }).payload,
        ),
      close: Scope.close(scope, Exit.void),
    }
  })

export const characterOf = <E>(replica: {
  readonly character: Effect.Effect<Option.Option<Character>, E>
}) => Effect.map(replica.character, Option.getOrUndefined)

/** Retries an assertion until it passes (sync is asynchronous by nature). */
export const eventually = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
  timeout = 5000,
) =>
  Effect.retry(effect, {
    schedule: Schedule.spaced("25 millis"),
    times: Math.ceil(timeout / 25),
  })

/** Runs a throwing assertion as an Effect failure, so `eventually` can retry it. */
export const check = (f: () => void) => Effect.try(f)
