import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import { EventJournal, EventLog, EventLogRemote } from "effect/eventlog"
import * as FiberHandle from "effect/FiberHandle"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { inspectPendingEntries } from "./JournalReplay.ts"
import type { ReplicaAddress, ReplicaPlatform } from "./ReplicaPlatform.ts"

export type Connection = "disconnected" | "connecting" | "connected"

export interface SyncState {
  readonly wantsOnline: boolean
  readonly connection: Connection
  readonly pending: number | undefined
  readonly lastSyncAt: number | undefined
  readonly lastProgressAt: number | undefined
}

export interface Diagnostics {
  readonly identityPublicKey: string
  readonly remoteId: string | undefined
  readonly journalEntries: number
  readonly recentEvents: ReadonlyArray<{
    readonly at: number
    readonly source: "local" | "remote" | "rehydrate"
    readonly event: string
    readonly summary: string
  }>
  readonly logs: ReadonlyArray<string>
}

export type DiagnosticsRef = SubscriptionRef.SubscriptionRef<Diagnostics>

export interface ConnectionPolicy {
  readonly _tag: "Controlled"
  readonly offlineKey: string
  readonly isAuthenticationFailure?: (error: unknown) => boolean
  readonly onAuthenticationFailure?: (
    unavailable: boolean,
  ) => Effect.Effect<void>
  readonly isAuthenticationUnavailable?: (error: unknown) => boolean
}

export interface SyncStatusOptions {
  readonly platform: ReplicaPlatform
  readonly userId: string
  readonly identity: EventLog.Identity["Service"]
  readonly registry: EventLog.Registry["Service"]
  readonly journal: EventJournal.EventJournal["Service"]
  readonly address: ReplicaAddress
  readonly database: string
  readonly diagnostics: DiagnosticsRef
  readonly transport?: SubscriptionRef.SubscriptionRef<
    "connected" | "disconnected"
  >
  readonly policy?: ConnectionPolicy
}

const limited = (items: ReadonlyArray<string>, item: string) =>
  [item, ...items].slice(0, 40)

const decodeRemoteId = (id: string) =>
  Schema.decodeUnknownEffect(Schema.Uint8ArrayFromBase64)(id).pipe(
    Effect.map((bytes) => bytes as EventJournal.RemoteId),
  )

/** Per-replica connection, pending and diagnostic state; the transport itself stays account-scoped. */
export const make = Effect.fn("SyncStatus.make")(function* (
  options: SyncStatusOptions,
) {
  const { platform, identity, registry, journal, address, userId, policy } =
    options
  const scope = yield* Scope.Scope
  const storageLayer = yield* Layer.buildWithScope(platform.persistent, scope)
  const sessionLayer = yield* Layer.buildWithScope(platform.session, scope)
  const persistent = Context.get(storageLayer, KeyValueStore.KeyValueStore)
  const session = Context.get(sessionLayer, KeyValueStore.KeyValueStore)
  const remoteKey = address.remoteIdKey
  const storedRemoteId = yield* persistent.get(remoteKey)
  const sync = yield* SubscriptionRef.make<SyncState>({
    wantsOnline: true,
    connection: "disconnected",
    pending: undefined,
    lastSyncAt: undefined,
    lastProgressAt: undefined,
  })
  const diagnostics = options.diagnostics
  if (storedRemoteId !== undefined) {
    yield* SubscriptionRef.update(diagnostics, (value) => ({
      ...value,
      remoteId: value.remoteId ?? storedRemoteId,
    }))
  }
  let revision = 0
  const bumpRevision = Effect.sync(() => revision++)
  const setConnection = (connection: Connection) =>
    (connection === "connected"
      ? SubscriptionRef.update(sync, (value) => ({
          ...value,
          pending: undefined,
        }))
      : Effect.void
    ).pipe(
      Effect.andThen(
        SubscriptionRef.update(sync, (value) => ({ ...value, connection })),
      ),
    )
  const accessAllowed = yield* SubscriptionRef.make(true)
  const controls = yield* Semaphore.make(1)
  const connection = yield* FiberHandle.make()
  let refreshNow: Effect.Effect<void> = Effect.void
  let remoteActive = false
  const connectionLayer = platform
    .remote({
      onConnect: setConnection("connected"),
      onDisconnect: setConnection("connecting"),
    })
    .pipe(Layer.provide(Layer.succeed(EventLog.Registry, registry)))
  const recordFailure = (cause: Cause.Cause<unknown>) =>
    Effect.gen(function* () {
      const line = Cause.pretty(cause)
      yield* SubscriptionRef.update(diagnostics, (value) => ({
        ...value,
        logs: limited(value.logs, line.slice(0, 600)),
      }))
      yield* Effect.logWarning("replica connection failed", cause)
      const error = Cause.findErrorOption(cause)
      if (policy !== undefined && error._tag === "Some") {
        const unavailable =
          policy.isAuthenticationUnavailable?.(error.value) ?? false
        if (policy.isAuthenticationFailure?.(error.value) || unavailable) {
          yield* policy.onAuthenticationFailure?.(unavailable) ?? Effect.void
        }
      }
    })
  const runConnection = Effect.gen(function* () {
    if (!(yield* SubscriptionRef.get(accessAllowed))) return
    if (
      policy !== undefined &&
      (yield* session.get(policy.offlineKey)) !== undefined
    )
      return
    yield* setConnection("connecting")
    yield* platform.registerIdentity(userId, identity)
    const remote = Context.get(
      yield* Layer.build(connectionLayer),
      EventLogRemote.EventLogRemote,
    )
    yield* persistent.set(remoteKey, Base64.encode(remote.id))
    yield* SubscriptionRef.update(diagnostics, (value) => ({
      ...value,
      remoteId: Base64.encode(remote.id),
    }))
    yield* refreshNow
    remoteActive = true
    if (options.transport !== undefined) {
      const state = yield* SubscriptionRef.get(options.transport)
      yield* setConnection(state === "connected" ? "connected" : "connecting")
    }
    return yield* Effect.never
  }).pipe(
    Effect.scoped,
    Effect.tapCause((cause) =>
      Cause.hasInterruptsOnly(cause) ? Effect.void : recordFailure(cause),
    ),
    Effect.retry(
      Schedule.min([
        Schedule.exponential("500 millis", 1.5),
        Schedule.spaced("5 seconds"),
      ]),
    ),
    Effect.ensuring(
      Effect.sync(() => {
        remoteActive = false
      }).pipe(Effect.andThen(setConnection("disconnected"))),
    ),
  )
  if (options.transport !== undefined) {
    yield* SubscriptionRef.changes(options.transport).pipe(
      Stream.runForEach((state) =>
        remoteActive
          ? setConnection(state === "connected" ? "connected" : "connecting")
          : Effect.void,
      ),
      Effect.forkScoped,
    )
  }
  const offlineOnOpen =
    policy !== undefined &&
    (yield* session.get(policy.offlineKey)) !== undefined
  const connect = controls.withPermit(
    Effect.gen(function* () {
      if (policy !== undefined) yield* session.remove(policy.offlineKey)
      yield* SubscriptionRef.update(sync, (value) => ({
        ...value,
        wantsOnline: true,
      }))
      if (yield* SubscriptionRef.get(accessAllowed)) {
        yield* FiberHandle.run(connection, runConnection, {
          onlyIfMissing: true,
        })
      }
    }),
  )
  const disconnect = controls.withPermit(
    Effect.gen(function* () {
      if (policy !== undefined) yield* session.set(policy.offlineKey, "1")
      yield* SubscriptionRef.update(sync, (value) => ({
        ...value,
        wantsOnline: false,
      }))
      yield* FiberHandle.clear(connection)
    }),
  )
  const setAccessAllowed = (allowed: boolean) =>
    controls.withPermit(
      Effect.gen(function* () {
        yield* SubscriptionRef.set(accessAllowed, allowed)
        if (!allowed) {
          yield* FiberHandle.clear(connection)
        } else if (
          policy === undefined ||
          (yield* session.get(policy.offlineKey)) === undefined
        ) {
          yield* FiberHandle.run(connection, runConnection, {
            onlyIfMissing: true,
          })
        }
      }),
    )
  const countPending = Effect.gen(function* () {
    const { remoteId } = yield* SubscriptionRef.get(diagnostics)
    if (remoteId === undefined) return undefined
    return (yield* inspectPendingEntries(
      journal,
      yield* decodeRemoteId(remoteId),
    )).length
  })
  const refresh = Effect.gen(function* () {
    const seenRevision = revision
    const count = (yield* journal.entries).length
    yield* SubscriptionRef.update(diagnostics, (value) =>
      value.journalEntries === count
        ? value
        : { ...value, journalEntries: count },
    )
    const pending = yield* countPending
    if (pending === undefined || seenRevision !== revision) return
    const now = Date.now()
    yield* SubscriptionRef.update(sync, (value) => {
      const synced = value.connection === "connected" && pending === 0
      const progressed =
        value.pending === undefined || pending < value.pending || pending === 0
      if (value.pending === pending && !synced && !progressed) return value
      return {
        ...value,
        pending,
        lastProgressAt: progressed ? now : value.lastProgressAt,
        lastSyncAt: synced ? now : value.lastSyncAt,
      }
    })
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("status refresh failed", cause),
    ),
  )
  refreshNow = refresh
  yield* refresh.pipe(
    Effect.repeat(Schedule.spaced("1 second")),
    Effect.forkScoped,
  )
  if (!offlineOnOpen) yield* connect
  else
    yield* SubscriptionRef.update(sync, (value) => ({
      ...value,
      wantsOnline: false,
    }))
  return {
    sync,
    diagnostics,
    connect,
    disconnect,
    setAccessAllowed,
    countPending,
    invalidatePending: bumpRevision.pipe(
      Effect.andThen(
        SubscriptionRef.update(sync, (value) => ({
          ...value,
          pending: undefined,
        })),
      ),
    ),
    refreshPending: refresh,
  }
})
