import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog, EventLogEncryption } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import { Reactivity } from "effect/reactivity"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  makeAppliedEntries,
  makeJournalReplay,
  replayAll,
  replaySelector,
  type ReplaySelection,
} from "./JournalReplay.ts"
import type { ReplicaResource } from "./ReplicaDescriptor.ts"
import type { ReplicaPlatform } from "./ReplicaPlatform.ts"
import * as SyncStatus from "./SyncStatus.ts"

export type { ReplaySelection } from "./JournalReplay.ts"

const loadIdentity = Effect.fnUntraced(function* (
  storage: KeyValueStore.KeyValueStore,
  storageKey: string,
) {
  const stored = yield* storage.get(storageKey)
  if (stored !== undefined) return EventLog.decodeIdentityString(stored)
  const identity = yield* EventLog.makeIdentity.pipe(
    Effect.provide(EventLogEncryption.layerSubtle),
  )
  yield* storage.set(storageKey, EventLog.encodeIdentityString(identity))
  return identity
})

export class StoredIdentityDecodeError extends Data.TaggedError(
  "StoredIdentityDecodeError",
)<{
  readonly cause: unknown
}> {}

export class ReplicaJournalError extends Data.TaggedError(
  "ReplicaJournalError",
)<{
  readonly cause: unknown
}> {}

export class ReplicaReplayError extends Data.TaggedError("ReplicaReplayError")<{
  readonly cause: unknown
}> {}

export class ReplicaInfrastructureError extends Data.TaggedError(
  "ReplicaInfrastructureError",
)<{
  readonly operation: "identity" | "metadata" | "sync-start"
  readonly cause: unknown
}> {}

/** A replica asked to replay an event tag its log does not declare. */
export class ReplicaReplaySelectionError extends Data.TaggedError(
  "ReplicaReplaySelectionError",
)<{
  readonly tag: string
}> {}

export const readExistingIdentity = Effect.fnUntraced(function* (
  storage: KeyValueStore.KeyValueStore,
  storageKey: string,
) {
  const stored = yield* storage.get(storageKey)
  if (stored === undefined) return undefined
  return yield* Effect.try({
    try: () => EventLog.decodeIdentityString(stored),
    catch: (cause) => new StoredIdentityDecodeError({ cause }),
  })
})

type ReplaySourceValue = "local" | "remote" | "rehydrate" | "cold-replay"

class ReplaySource extends Context.Reference<ReplaySourceValue>(
  "Replica/ReplaySource",
  { defaultValue: () => "remote" },
) {}

/**
 * Factual boot line. `All` rebuilds the in-memory handlers from the journal; a
 * selection never claims a structured row rebuild, because those rows come from
 * the cached account projection.
 */
const replaySummary = (selection: ReplaySelection, entries: number) =>
  selection._tag === "All"
    ? `rebuilt from ${entries} journal entries`
    : `${entries} journal entries; ${
        selection.tags.length === 0
          ? "no volatile replay"
          : `replaying ${selection.tags.join(", ")} only`
      }; structured rows from the cached projection`

export interface NativeResource {
  readonly resource: ReplicaResource
  readonly resourceKey: string
  readonly identityStorageKey: string
  readonly compaction: Layer.Layer<never, never, EventLog.Registry>
  /** Compactors used only to build the initial projection, never for remote import. */
  readonly coldReplayCompaction?: Layer.Layer<never, never, EventLog.Registry>
  readonly syncPolicy:
    | { readonly _tag: "AlwaysOnline" }
    | Omit<SyncStatus.ConnectionPolicy, "offlineKey">
}

export interface NativeRuntime {
  /** Serialize native live handlers with replay, then record successful application. */
  readonly handle: <A, E, R>(
    entry: EventJournal.Entry,
    effect: Effect.Effect<A, E, R>,
    event?: { readonly event: string; readonly summary: string },
  ) => Effect.Effect<A, E, R>
}

/** Open a native schema directly, without rebuilding a parallel descriptor. */
export const openLog = <
  Group extends import("effect/eventlog").EventGroup.AnyWithProps,
  Services,
  E,
  R,
>(
  config: NativeResource,
  log: EventLog.EventLogSchema<Group>,
  handlers: (runtime: NativeRuntime) => Layer.Layer<Services, E, R>,
  userId: string,
  platform: ReplicaPlatform,
  options: ReplicaOpenOptions = { _tag: "Default" },
  selection: ReplaySelection = replayAll,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.Scope
    const { resource } = config
    const declared = new Set<string>()
    for (const group of log.groups) {
      for (const tag of Object.keys(group.events)) declared.add(tag)
    }
    if (selection._tag === "Only") {
      for (const tag of selection.tags) {
        if (!declared.has(tag))
          return yield* new ReplicaReplaySelectionError({ tag })
      }
    }
    const selects = replaySelector(selection)
    const resourceKey = yield* Schema.decodeEffect(resource.keySchema)(
      config.resourceKey,
    )
    const logicalDatabase = resource.journalDatabase(resourceKey)
    const address = platform.resolveAddress(logicalDatabase)
    const database = address.database
    const storeId = resource.make(resourceKey)
    const storageLayer = yield* Layer.buildWithScope(platform.persistent, scope)
    const storage = Context.get(storageLayer, KeyValueStore.KeyValueStore)
    const identity = yield* platform
      .withIdentityLock(
        userId,
        loadIdentity(storage, config.identityStorageKey),
      )
      .pipe(
        Effect.mapError(
          (cause) =>
            new ReplicaInfrastructureError({ operation: "identity", cause }),
        ),
      )
    const remoteId = yield* storage
      .get(address.remoteIdKey)
      .pipe(
        Effect.mapError(
          (cause) =>
            new ReplicaInfrastructureError({ operation: "metadata", cause }),
        ),
      )
    const diagnostics = yield* SubscriptionRef.make<SyncStatus.Diagnostics>({
      identityPublicKey: identity.publicKey,
      remoteId: remoteId ?? undefined,
      journalEntries: 0,
      recentEvents: [],
      logs: [],
    })
    const applied = makeAppliedEntries()
    const projection = yield* Semaphore.make(1)
    const handle = <A, E, R>(
      entry: EventJournal.Entry,
      effect: Effect.Effect<A, E, R>,
      event?: { readonly event: string; readonly summary: string },
    ) =>
      Effect.gen(function* () {
        const source = yield* ReplaySource
        const result = yield* source === "rehydrate"
          ? effect
          : projection.withPermit(effect)
        if (source === "rehydrate" || source === "cold-replay") return result
        if (selects(entry)) yield* applied.mark(entry)
        if (event !== undefined) {
          yield* SubscriptionRef.update(diagnostics, (value) => ({
            ...value,
            recentEvents: [
              {
                at: Date.now(),
                source,
                event: event.event,
                summary: event.summary,
              },
              ...value.recentEvents,
            ].slice(0, 40),
          }))
        }
        return result
      })
    const implementation = handlers({ handle })
    const journalContext = yield* Layer.buildWithScope(
      // Platform journal failures are converted to a tagged boundary error here.
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
      platform.journal(database),
      scope,
    ).pipe(Effect.mapError((cause) => new ReplicaJournalError({ cause })))
    const eventLogLayer = Layer.merge(implementation, config.compaction).pipe(
      Layer.provideMerge(EventLog.layerEventLog),
    )
    const context = yield* Layer.buildWithScope(
      eventLogLayer.pipe(
        Layer.provideMerge(
          Layer.succeed(
            EventJournal.EventJournal,
            Context.get(journalContext, EventJournal.EventJournal),
          ),
        ),
        Layer.provide(Layer.succeed(EventLog.Identity, identity)),
        Layer.provide(Layer.succeed(EventLog.CurrentStoreId, storeId)),
      ),
      scope,
    )
    const registry = Context.get(context, EventLog.Registry)
    const coldReplayCompaction = config.coldReplayCompaction
    const coldReplayCompactors =
      coldReplayCompaction === undefined
        ? registry.compactors
        : yield* Effect.gen(function* () {
            // Keep view-only compaction out of EventLog's remote-import registry.
            const coldRegistryContext = yield* Layer.buildWithScope(
              Layer.provideMerge(coldReplayCompaction, EventLog.layerRegistry),
              scope,
            )
            return new Map([
              ...registry.compactors,
              ...Context.get(coldRegistryContext, EventLog.Registry).compactors,
            ])
          })
    const journal = Context.get(context, EventJournal.EventJournal)
    const reactivity = yield* Reactivity.make
    const replay = EventLog.makeReplayFromRemote({
      handlers: registry.handlers,
      storeId,
      identity,
      reactivity,
      reactivityKeys: registry.reactivityKeys,
      logAnnotations: { service: "Replica", effect: "replay" },
    })
    const replayCoordinator = yield* makeJournalReplay(
      database,
      journal,
      applied,
      (entry, conflicts, coldReplay) =>
        // EventLog's dynamic replay registry erases handler errors to `unknown`;
        // keep that at this boundary as a tagged error with the original cause.
        // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
        replay({ entry, conflicts }).pipe(
          Effect.mapError((cause) => new ReplicaReplayError({ cause })),
          Effect.provideService(
            ReplaySource,
            coldReplay ? "cold-replay" : "rehydrate",
          ),
        ),
      (effect) => projection.withPermit(effect),
      platform.recoveryHints,
      (entries) =>
        SubscriptionRef.update(diagnostics, (value) => ({
          ...value,
          journalEntries: entries.length,
        })),
      "replica journal refresh failed",
      coldReplayCompactors,
      selection,
    )
    yield* SubscriptionRef.update(diagnostics, (value) => ({
      ...value,
      journalEntries: replayCoordinator.initialEntries.length,
      recentEvents: [
        {
          at: Date.now(),
          source: "rehydrate" as const,
          event: "boot",
          summary: replaySummary(
            selection,
            replayCoordinator.initialEntries.length,
          ),
        },
        ...value.recentEvents,
      ].slice(0, 40),
    }))
    const client = yield* EventLog.makeClient(log).pipe(
      Effect.provideContext(context),
    )
    const status = yield* SyncStatus.make({
      platform,
      userId,
      identity,
      registry,
      journal,
      address,
      database,
      diagnostics,
      ...(options._tag === "AccountTransport"
        ? { transport: options.transport }
        : {}),
      ...(config.syncPolicy._tag === "Controlled"
        ? {
            policy: {
              ...config.syncPolicy,
              offlineKey: address.offlineKey,
            },
          }
        : {}),
    }).pipe(
      Effect.mapError(
        (cause) =>
          new ReplicaInfrastructureError({ operation: "sync-start", cause }),
      ),
    )
    const write = (item: Parameters<typeof client>[0]) =>
      status.invalidatePending.pipe(
        Effect.andThen(
          client(item).pipe(Effect.provideService(ReplaySource, "local")),
        ),
        Effect.tap(status.refreshPending),
      )
    return {
      context,
      client: write,
      identity,
      storeId,
      journal,
      registry,
      sync: status.sync,
      diagnostics: status.diagnostics,
      connect: status.connect,
      disconnect: status.disconnect,
      setAccessAllowed: status.setAccessAllowed,
      countPending: status.countPending,
    }
  })

export type ReplicaOpenOptions =
  | { readonly _tag: "Default" }
  | {
      readonly _tag: "AccountTransport"
      readonly transport: SubscriptionRef.SubscriptionRef<
        "connected" | "disconnected"
      >
    }
