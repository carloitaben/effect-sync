import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventLogMessage } from "effect/eventlog"
import * as Layer from "effect/Layer"
import type * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  CharacterCompaction,
  CharacterDefinition,
  CharacterDocumentCompaction,
  UpdateCharacterDocument,
  WriteCharacter,
  WriteOutfit,
} from "../character/Character.ts"
import { CharacterDescriptor } from "../character/CharacterDescriptor.ts"
import * as Handlers from "../character/CharacterHandlers.ts"
import { Local, makeLocal } from "../character/CharacterLocal.ts"
import { characterPresenceOf } from "../character/CharacterProjection.ts"
import {
  CharacterProjectionRuntime,
  make as makeCharacterProjectionRuntime,
} from "../character/CharacterProjectionRuntime.ts"
import { DirectoryCacheService } from "../directory/CacheService.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import { replayAll, replayOnly } from "../replication/JournalReplay.ts"
import * as Mutation from "../replication/Mutation.ts"
import * as ReplicaRuntime from "../replication/Replica.ts"
import * as SyncStatus from "../replication/SyncStatus.ts"

export { Local } from "../character/CharacterLocal.ts"

export interface ReplicaConfig {
  readonly userId: string
  readonly characterId: string
}

/**
 * Everything environment-specific. The browser uses IndexedDB, a WebSocket and
 * localStorage; tests use an in-memory journal and an in-process server.
 */
export type { ReplicaPlatform } from "../replication/ReplicaPlatform.ts"

export type SyncState = SyncStatus.SyncState

export const journalDatabase = (config: ReplicaConfig) =>
  CharacterDescriptor.resource.journalDatabase(config.characterId)
export const remoteIdKey = (database: string) =>
  `eventlog-remote-id:${database}`
export const identityStorageKey = (userId: string) =>
  `eventlog-identity:${userId}`

export const StoredIdentityDecodeError =
  ReplicaRuntime.StoredIdentityDecodeError

export const readExistingIdentity = (
  storage: KeyValueStore.KeyValueStore,
  userId: string,
) => ReplicaRuntime.readExistingIdentity(storage, identityStorageKey(userId))

const memoryLocals = (characterId: string) =>
  Layer.effect(
    Local,
    Effect.gen(function* () {
      const writer = yield* Mutation.ClientWriter
      const state = yield* Handlers.Projection
      return yield* makeLocal({
        write: (update) =>
          writer.write(UpdateCharacterDocument, { characterId, update }),
        changes: Stream.empty,
        readPresence: state.initializationLock.withPermit(
          SubscriptionRef.get(state.presence),
        ),
        readPersistedPresence: state.initializationLock.withPermit(
          SubscriptionRef.get(state.presence),
        ),
        afterStructuredWrite: () => Effect.void,
      })
    }),
  ).pipe(Layer.provideMerge(Handlers.projectionLayer))

/** The account runtime did not supply its shared projection owner. */
class CharacterProjectionUnavailable extends Data.TaggedError(
  "CharacterProjectionUnavailable",
)<{}> {
  override readonly message =
    "persistent characters require the account projection owner from the account runtime"
}

const persistentRuntime = (characterId: string) =>
  Layer.effect(
    CharacterProjectionRuntime,
    Effect.gen(function* () {
      const bound = yield* BrowserReplica.BoundOwner
      const projection = bound.account.projection
      if (projection === undefined)
        return yield* new CharacterProjectionUnavailable()
      return yield* makeCharacterProjectionRuntime({
        characterId,
        owner: projection,
        platform: bound.account.platform,
      })
    }),
  )

/**
 * Only structured character/outfit commits await projection materialization.
 * A text-only Yjs document write never scans the structured journal on write.
 */
export const awaitsStructuredMaterialization = (operation: string) =>
  operation === WriteCharacter.name || operation === WriteOutfit.name

const persistentLocals = (characterId: string) => {
  const runtime = persistentRuntime(characterId)
  return Layer.effect(
    Local,
    Effect.gen(function* () {
      const writer = yield* Mutation.ClientWriter
      const projection = yield* CharacterProjectionRuntime
      const cache = yield* DirectoryCacheService
      return yield* makeLocal({
        write: (update) =>
          writer.write(UpdateCharacterDocument, { characterId, update }),
        changes: projection.changes,
        readPresence: projection.all.pipe(
          Effect.map((rows) => characterPresenceOf(rows)),
        ),
        readPersistedPresence: projection.persisted.pipe(
          Effect.map((rows) => characterPresenceOf(rows)),
        ),
        afterStructuredWrite: (operation) =>
          operation === WriteCharacter.name
            ? projection.afterWrite.pipe(
                Effect.andThen(
                  projection.persisted.pipe(
                    Effect.flatMap((rows) =>
                      cache.recordLocalProjection(
                        characterId,
                        characterPresenceOf(rows),
                        true,
                      ),
                    ),
                    // The journal is already durable. A cache failure is
                    // published on the cache service for visible directory
                    // guidance; it never rejects or retries the committed write.
                    Effect.catchCause((cause) =>
                      Effect.logWarning(
                        "directory pending projection after write failed",
                        cause,
                      ).pipe(Effect.asVoid),
                    ),
                  ),
                ),
              )
            : projection.afterWrite,
      })
    }),
  ).pipe(
    Layer.provideMerge(runtime),
    Layer.flatMap((context) => {
      const local = Context.get(context, Local)
      return Layer.merge(
        Layer.succeedContext(context),
        Mutation.clientLifecycleLayer({
          afterApply: () => Effect.void,
          // Only structured writes await materialization; a text-only
          // document update never scans the structured journal on write.
          afterWrite: (operation) =>
            awaitsStructuredMaterialization(operation)
              ? local.afterStructuredWrite(operation)
              : Effect.void,
        }),
      )
    }),
  )
}

export const owner = <E, R>(
  account: Layer.Layer<BrowserReplica.Owner, E, R>,
  characterId: string,
) =>
  BrowserReplica.bindOwner(account, (userId) => ({
    resource: CharacterDescriptor.resource,
    resourceKey: characterId,
    identityStorageKey: identityStorageKey(userId),
    compaction: CharacterCompaction,
    coldReplayCompaction: CharacterDocumentCompaction,
    syncPolicy: {
      _tag: "Controlled",
      isAuthenticationFailure,
      isAuthenticationUnavailable,
      onAuthenticationFailure: (unavailable) =>
        Effect.sync(() => {
          if (typeof window !== "undefined") {
            window.dispatchEvent(
              new CustomEvent(
                unavailable
                  ? "effect-sync:auth-unavailable"
                  : "effect-sync:auth-required",
              ),
            )
          }
        }),
    },
  }))

/** Explicit in-memory character adapter (tests and the independent cold oracle). */
export const layerMemory = <E, R>(
  owner: Layer.Layer<BrowserReplica.BoundOwner, E, R>,
  characterId: string,
) =>
  BrowserReplica.layer(owner, {
    name: "character",
    definition: CharacterDefinition,
    locals: memoryLocals(characterId),
    handlers: Layer.merge(
      Handlers.memoryMutationLayer,
      Handlers.memoryQueryLayer,
    ),
    changes: Handlers.memoryChanges,
    replay: replayAll,
  })

/**
 * Production character vertical. Structured character/outfit state is derived
 * from the durable journal into the account projection; only the in-memory Yjs
 * document is rebuilt from journal hydration (plus its cold compaction). The
 * account projection owner is shared with bookmarks and other characters of the
 * same account.
 */
export const layer = <E, R>(
  owner: Layer.Layer<BrowserReplica.BoundOwner, E, R>,
  characterId: string,
) =>
  BrowserReplica.layer(owner, {
    name: "character",
    definition: CharacterDefinition,
    locals: persistentLocals(characterId),
    handlers: Layer.merge(
      Handlers.persistentMutationLayer,
      Handlers.persistentQueryLayer,
    ),
    changes: Handlers.persistentChanges,
    // Structured rows and outfits live in the durable projection; only Yjs
    // document updates are volatile per tab.
    replay: replayOnly([UpdateCharacterDocument.name]),
  })

const isAuthenticationFailure = (error: unknown): boolean => {
  if (EventLogMessage.EventLogProtocolError.is(error)) {
    return error.code === "Unauthorized"
  }
  return (
    typeof error === "object" &&
    error !== null &&
    (("cause" in error && isAuthenticationFailure(error.cause)) ||
      ("reason" in error && isAuthenticationFailure(error.reason)))
  )
}

const isAuthenticationUnavailable = (error: unknown): boolean => {
  if (
    typeof error === "object" &&
    error !== null &&
    "_tag" in error &&
    error._tag === "SessionRpcAuthUnavailable"
  ) {
    return true
  }
  return (
    typeof error === "object" &&
    error !== null &&
    (("cause" in error && isAuthenticationUnavailable(error.cause)) ||
      ("reason" in error && isAuthenticationUnavailable(error.reason)))
  )
}
