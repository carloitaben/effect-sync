import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal, EventLogMessage } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  type Character,
  CharacterCompaction,
  CharacterDefinition,
  CharacterDocumentCompaction,
  CharacterRow,
  UpdateCharacterDocument,
} from "../character/Character.ts"
import { CharacterDescriptor } from "../character/CharacterDescriptor.ts"
import * as Handlers from "../character/CharacterHandlers.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as Mutation from "../replication/Mutation.ts"
import * as ReplicaRuntime from "../replication/Replica.ts"
import * as SyncStatus from "../replication/SyncStatus.ts"
import * as Bridge from "./YjsEventLogBridge.ts"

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

type DocumentWriter = (
  update: Uint8Array,
) => Effect.Effect<
  void,
  | BrowserReplica.UnknownOperation
  | Mutation.ClientUnavailable
  | Mutation.ClientMutationNotDeclared
  | EventJournal.EventJournalError
>

const makeLocal = (write: DocumentWriter) =>
  Effect.gen(function* () {
    const state = yield* Handlers.Projection
    const bridge = yield* Bridge.make({ doc: state.doc, write })
    return {
      doc: state.doc,
      docStats: SubscriptionRef.get(bridge.stats),
      docStatsChanges: SubscriptionRef.changes(bridge.stats),
      scalarCommits: SubscriptionRef.get(state.scalarCommits),
      scalarCommitChanges: SubscriptionRef.changes(state.scalarCommits),
      recordScalarCommit: SubscriptionRef.update(
        state.scalarCommits,
        (count) => count + 1,
      ),
      bootstrapIfUninitialized: (character: Character) =>
        state.initializationLock.withPermit(
          Effect.gen(function* () {
            const source = yield* SubscriptionRef.get(state.initialization)
            if (source !== "uninitialized") return false
            yield* SubscriptionRef.set(state.character, Option.some(character))
            yield* SubscriptionRef.set(state.initialization, "bootstrap")
            return true
          }),
        ),
    } as const
  })

/** The live document and trusted bootstrap belong to the local replica scope. */
export class Local extends Context.Service<
  Local,
  Effect.Success<ReturnType<typeof makeLocal>>
>()("CharacterReplica/Local") {}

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

export const layer = <E, R>(
  owner: Layer.Layer<BrowserReplica.BoundOwner, E, R>,
  characterId: string,
) =>
  BrowserReplica.layer(owner, {
    name: "character",
    definition: CharacterDefinition,
    locals: Layer.merge(
      Layer.effect(
        Local,
        Effect.flatMap(Mutation.ClientWriter, (writer) =>
          makeLocal((update) =>
            writer.write(UpdateCharacterDocument, { characterId, update }),
          ),
        ),
      ),
      Layer.effect(
        Mutation.ClientLifecycle,
        Effect.map(Handlers.Projection, (state) => ({
          afterApply: (operation: string) =>
            operation === CharacterRow.tag
              ? SubscriptionRef.update(state.initialization, (source) =>
                  source === "uninitialized" ? "journal" : source,
                )
              : Effect.void,
          afterWrite: () => Effect.void,
        })),
      ),
    ).pipe(Layer.provideMerge(Handlers.projectionLayer)),
    handlers: Layer.merge(Handlers.mutationLayer, Handlers.queryLayer),
    changes: Effect.map(Handlers.Projection, (state) =>
      Stream.mergeAll(
        [
          Stream.as(SubscriptionRef.changes(state.character), undefined),
          Stream.as(SubscriptionRef.changes(state.initialization), undefined),
          Stream.as(state.outfits.changes, undefined),
        ],
        { concurrency: "unbounded" },
      ),
    ),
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
