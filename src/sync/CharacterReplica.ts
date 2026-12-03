import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventLog, EventLogMessage, EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as Y from "yjs"
import {
  type Character as CharacterModel,
  CharacterCompaction,
  CharacterDocumentCompaction,
  CharacterRow,
  OutfitRow,
} from "../character/Character.ts"
import { CharacterDescriptor } from "../character/CharacterDescriptor.ts"
import type { Outfit } from "../character/Outfit.ts"
import * as ReplicaRuntime from "../replication/Replica.ts"
import {
  make as makeDefinition,
  type ReplicaDefinitionRuntime,
} from "../replication/ReplicaDefinition.ts"
import { makeMapProjection } from "../replication/RowProjection.ts"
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

export type TransportState = "disconnected" | "connected"
export type Connection = SyncStatus.Connection
export type SyncState = SyncStatus.SyncState
export type LoggedEvent = SyncStatus.Diagnostics["recentEvents"][number]
export type DebugState = SyncStatus.Diagnostics

export const journalDatabase = (config: ReplicaConfig) =>
  CharacterDescriptor.resource.journalDatabase(config.characterId)
export const remoteIdKey = (database: string) =>
  `eventlog-remote-id:${database}`
const offlineKey = (config: ReplicaConfig) =>
  `eventlog-offline:${journalDatabase(config)}`
export const identityStorageKey = (userId: string) =>
  `eventlog-identity:${userId}`

export const StoredIdentityDecodeError =
  ReplicaRuntime.StoredIdentityDecodeError

export const readExistingIdentity = (
  storage: KeyValueStore.KeyValueStore,
  userId: string,
) => ReplicaRuntime.readExistingIdentity(storage, identityStorageKey(userId))

export interface CharacterProjection {
  readonly character: Effect.Effect<Option.Option<CharacterModel>>
  readonly characterChanges: import("effect/Stream").Stream<
    Option.Option<CharacterModel>
  >
  /** True once a character-row journal event or trusted bootstrap materializes it. */
  readonly characterInitialized: Effect.Effect<boolean>
  readonly characterInitializedChanges: import("effect/Stream").Stream<boolean>
  readonly outfit: {
    readonly get: (id: Outfit["id"]) => Effect.Effect<Outfit | undefined>
    readonly all: Effect.Effect<ReadonlyArray<Outfit>>
    readonly changes: import("effect/Stream").Stream<ReadonlyArray<Outfit>>
  }
  readonly doc: Y.Doc
  readonly docStats: Effect.Effect<Bridge.BridgeStats>
  readonly docStatsChanges: import("effect/Stream").Stream<Bridge.BridgeStats>
  readonly scalarCommits: Effect.Effect<number>
  readonly scalarCommitChanges: import("effect/Stream").Stream<number>
}

/** Internal capability for trusted feature adapters to seed an uninitialized replica. */
export interface CharacterBootstrapService {
  readonly bootstrapIfUninitialized: (
    character: CharacterModel,
  ) => Effect.Effect<boolean>
}

export class CharacterReplicaService extends Context.Service<
  CharacterReplicaService,
  CharacterProjection
>()("CharacterReplica/Character") {}

export class CharacterReplicaBootstrap extends Context.Service<
  CharacterReplicaBootstrap,
  CharacterBootstrapService
>()("CharacterReplica/Bootstrap") {}

const describeRow = (payload: {
  readonly _tag: string
  readonly fields?: object
}) =>
  payload._tag === "patch"
    ? `patch ${JSON.stringify(payload.fields)}`
    : payload._tag

const outfitKey = (characterId: string, outfitId: Outfit["id"]) =>
  JSON.stringify([characterId, outfitId])

interface CharacterProjectionState {
  readonly character: SubscriptionRef.SubscriptionRef<
    Option.Option<CharacterModel>
  >
  readonly initialization: SubscriptionRef.SubscriptionRef<
    "uninitialized" | "journal" | "bootstrap"
  >
  readonly initializationLock: Semaphore.Semaphore
  readonly outfits: SubscriptionRef.SubscriptionRef<ReadonlyMap<string, Outfit>>
  readonly outfit: CharacterProjection["outfit"]
  readonly doc: Y.Doc
  readonly scalarCommits: SubscriptionRef.SubscriptionRef<number>
}

class Projection extends Context.Service<
  Projection,
  CharacterProjectionState
>()("CharacterReplica/Projection") {}

const projectionLayer = (config: ReplicaConfig) =>
  Layer.effect(
    Projection,
    Effect.gen(function* () {
      const outfits = yield* makeMapProjection<Outfit, string>((row) =>
        outfitKey(row.characterId, row.id),
      )
      return {
        character: yield* SubscriptionRef.make<Option.Option<CharacterModel>>(
          Option.none(),
        ),
        initialization: yield* SubscriptionRef.make<
          "uninitialized" | "journal" | "bootstrap"
        >("uninitialized"),
        initializationLock: yield* Semaphore.make(1),
        outfits: outfits.ref,
        outfit: {
          get: (id: Outfit["id"]) =>
            Effect.map(SubscriptionRef.get(outfits.ref), (rows) =>
              rows.get(outfitKey(config.characterId, id)),
            ),
          all: outfits.view.all,
          changes: outfits.view.changes,
        },
        doc: new Y.Doc(),
        scalarCommits: yield* SubscriptionRef.make(0),
      } satisfies CharacterProjectionState
    }),
  )

const serviceLayer = (config: ReplicaConfig) =>
  Layer.merge(
    Layer.effect(
      CharacterReplicaService,
      Effect.gen(function* () {
        const state = yield* Projection
        const client = yield* EventLog.makeClient(
          EventLog.schema(CharacterDescriptor.events),
        )
        const bridge = yield* Bridge.make({
          doc: state.doc,
          write: (update) =>
            client({
              event: "CharacterDocumentUpdated.v1",
              payload: { characterId: config.characterId, update },
            }),
        })
        return {
          character: SubscriptionRef.get(state.character),
          characterChanges: SubscriptionRef.changes(state.character),
          characterInitialized: Effect.map(
            SubscriptionRef.get(state.initialization),
            (source) => source !== "uninitialized",
          ),
          characterInitializedChanges: Stream.map(
            SubscriptionRef.changes(state.initialization),
            (source) => source !== "uninitialized",
          ),
          outfit: state.outfit,
          doc: state.doc,
          docStats: SubscriptionRef.get(bridge.stats),
          docStatsChanges: SubscriptionRef.changes(bridge.stats),
          scalarCommits: SubscriptionRef.get(state.scalarCommits),
          scalarCommitChanges: SubscriptionRef.changes(state.scalarCommits),
        } satisfies CharacterProjection
      }),
    ),
    Layer.effect(
      CharacterReplicaBootstrap,
      Effect.gen(function* () {
        const state = yield* Projection
        return {
          bootstrapIfUninitialized: (character: CharacterModel) =>
            state.initializationLock.withPermit(
              Effect.gen(function* () {
                const source = yield* SubscriptionRef.get(state.initialization)
                if (source !== "uninitialized") return false
                yield* SubscriptionRef.set(
                  state.character,
                  Option.some(character),
                )
                yield* SubscriptionRef.set(state.initialization, "bootstrap")
                return true
              }),
            ),
        } satisfies CharacterBootstrapService
      }),
    ),
  )

const handlerLayer = (runtime: ReplicaDefinitionRuntime) =>
  Layer.unwrap(
    Effect.map(Projection, (state) =>
      EventLog.group(CharacterDescriptor.events, (handlers) =>
        handlers
          .handle("CharacterRow.v1", (options) =>
            runtime
              .handle(
                options.entry,
                state.initializationLock.withPermit(
                  EventRow.handler(CharacterRow, {
                    set: (row) =>
                      SubscriptionRef.set(state.character, Option.some(row)),
                    patch: (_id, fields) =>
                      SubscriptionRef.update(
                        state.character,
                        Option.map((row) => ({ ...row, ...fields })),
                      ),
                    remove: () =>
                      SubscriptionRef.set(state.character, Option.none()),
                  })(options),
                ),
                {
                  event: "CharacterRow.v1",
                  summary: describeRow(options.payload),
                },
              )
              .pipe(
                Effect.tap(() =>
                  SubscriptionRef.update(state.initialization, (source) =>
                    source === "uninitialized" ? "journal" : source,
                  ),
                ),
              ),
          )
          .handle("CharacterDocumentUpdated.v1", ({ payload, entry }) =>
            runtime.handle(
              entry,
              Effect.sync(() => Bridge.applyFromLog(state.doc, payload.update)),
              {
                event: "CharacterDocumentUpdated.v1",
                summary: `${payload.update.byteLength}B Yjs update`,
              },
            ),
          )
          .handle("OutfitRow.v1", (options) =>
            runtime.handle(
              options.entry,
              EventRow.handler(OutfitRow, {
                set: (row) =>
                  SubscriptionRef.update(state.outfits, (rows) =>
                    new Map(rows).set(outfitKey(row.characterId, row.id), row),
                  ),
                patch: (key, fields) =>
                  SubscriptionRef.update(state.outfits, (rows) => {
                    const id = outfitKey(key.characterId, key.id)
                    const row = rows.get(id)
                    return row === undefined
                      ? rows
                      : new Map(rows).set(id, { ...row, ...fields })
                  }),
                remove: (key) =>
                  SubscriptionRef.update(state.outfits, (rows) => {
                    const id = outfitKey(key.characterId, key.id)
                    if (!rows.has(id)) return rows
                    const next = new Map(rows)
                    next.delete(id)
                    return next
                  }),
              })(options),
              {
                event: "OutfitRow.v1",
                summary: describeRow(options.payload),
              },
            ),
          ),
      ),
    ),
  )

export const definition = makeDefinition<
  ReplicaConfig,
  typeof CharacterDescriptor.events,
  CharacterReplicaService | CharacterReplicaBootstrap,
  never,
  EventLog.EventLog | EventLog.Registry
>({
  descriptor: CharacterDescriptor,
  resourceKey: (config: ReplicaConfig) => config.characterId,
  userId: (config: ReplicaConfig) => config.userId,
  identityStorageKey: (config: ReplicaConfig) =>
    identityStorageKey(config.userId),
  compaction: CharacterCompaction,
  coldReplayCompaction: CharacterDocumentCompaction,
  syncPolicy: {
    _tag: "Controlled" as const,
    policy: (config: ReplicaConfig) => ({
      _tag: "Controlled" as const,
      offlineKey: offlineKey(config),
      isAuthenticationFailure,
      isAuthenticationUnavailable,
      onAuthenticationFailure: (unavailable: boolean) =>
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
    }),
  },
  layer: (config: ReplicaConfig, runtime: ReplicaDefinitionRuntime) =>
    Layer.merge(serviceLayer(config), handlerLayer(runtime)).pipe(
      Layer.provide(projectionLayer(config)),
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

export type CharacterReplica = CharacterProjection
