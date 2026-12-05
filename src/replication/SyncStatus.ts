import * as Cause from "effect/Cause"
import * as Clock from "effect/Clock"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import { EventJournal, EventLog, EventLogRemote } from "effect/eventlog"
import * as FiberHandle from "effect/FiberHandle"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schedule from "effect/Schedule"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { decodeRemoteId, inspectPendingEntries } from "./JournalReplay.ts"
import type {
  ReplicaAddress,
  ReplicaLease,
  ReplicaPlatform,
} from "./ReplicaPlatform.ts"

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
  /**
   * Character replicas whose journal already holds pending local entries wait
   * for an access decision before opening the transport.
   */
  readonly gateOnPendingAccess?: boolean
}

export interface SyncStatusOptions {
  readonly platform: ReplicaPlatform
  readonly userId: string
  readonly identity: EventLog.Identity["Service"]
  readonly registry: EventLog.Registry["Service"]
  readonly journal: EventJournal.EventJournal["Service"]
  readonly address: ReplicaAddress
  readonly lease: ReplicaLease
  readonly database: string
  readonly diagnostics: DiagnosticsRef
  readonly transport?: SubscriptionRef.SubscriptionRef<
    "connected" | "disconnected"
  >
  readonly policy?: ConnectionPolicy
}

const limited = (items: ReadonlyArray<string>, item: string) =>
  [item, ...items].slice(0, 40)

class SyncStatusPlatformFailure extends Data.TaggedError(
  "SyncStatusPlatformFailure",
)<{
  readonly operation: "register-identity" | "remote-layer"
  readonly cause: unknown
}> {}

/** Per-replica connection, pending and diagnostic state; the transport itself stays account-scoped. */
export const make = Effect.fn("SyncStatus.make")(function* (
  options: SyncStatusOptions,
) {
  const {
    platform,
    identity,
    registry,
    journal,
    address,
    lease,
    userId,
    policy,
  } = options
  const scope = yield* Scope.Scope
  const storageLayer = yield* Layer.buildWithScope(platform.persistent, scope)
  const sessionLayer = yield* Layer.buildWithScope(platform.session, scope)
  const persistent = Context.get(storageLayer, KeyValueStore.KeyValueStore)
  const session = Context.get(sessionLayer, KeyValueStore.KeyValueStore)
  const remoteKey = address.remoteIdKey
  const storedRemoteId = yield* persistent.get(remoteKey)
  // A journal that still holds unacknowledged local entries may predate an
  // access change. Do not open the transport until access is resolved.
  const startPending =
    storedRemoteId === undefined
      ? yield* journal.entries.pipe(
          Effect.map((entries) => entries.length),
          Effect.orElseSucceed(() => 0),
        )
      : yield* decodeRemoteId(storedRemoteId).pipe(
          Effect.flatMap((remoteId) =>
            inspectPendingEntries(journal, remoteId),
          ),
          Effect.map((entries) => entries.length),
          Effect.orElseSucceed(() => 1),
        )
  const gated = policy?.gateOnPendingAccess === true && startPending > 0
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
    SubscriptionRef.update(sync, (value) => ({
      ...value,
      connection,
      pending: connection === "connected" ? undefined : value.pending,
    }))
  const accessAllowed = yield* SubscriptionRef.make(!gated)
  const controls = yield* Semaphore.make(1)
  const connection = yield* FiberHandle.make()
  let refreshNow: Effect.Effect<void> = Effect.void
  let remoteActive = false
  // The remote layer's native acquisition error is mapped at build below.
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
      const authenticationError =
        error._tag === "Some" &&
        error.value instanceof SyncStatusPlatformFailure
          ? error.value.cause
          : error._tag === "Some"
            ? error.value
            : undefined
      if (policy !== undefined && authenticationError !== undefined) {
        const unavailable =
          policy.isAuthenticationUnavailable?.(authenticationError) ?? false
        if (
          policy.isAuthenticationFailure?.(authenticationError) ||
          unavailable
        ) {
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
    yield* lease.assertCurrent
    yield* setConnection("connecting")
    // ReplicaPlatform.registerIdentity declares unknown; preserve it in a tagged boundary error.
    // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
    yield* platform.registerIdentity(userId, identity).pipe(
      Effect.mapError(
        (cause) =>
          new SyncStatusPlatformFailure({
            operation: "register-identity",
            cause,
          }),
      ),
    )
    // Layer.build exposes the remote's native acquisition error; map it now.
    const remoteContext = yield* Layer.build(connectionLayer).pipe(
      Effect.mapError(
        (cause) =>
          new SyncStatusPlatformFailure({ operation: "remote-layer", cause }),
      ),
    )
    const remote = Context.get(remoteContext, EventLogRemote.EventLogRemote)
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
      // Record the preference first, but only publish "offline" once the
      // transport has actually stopped. Publishing earlier let a write that
      // landed in the interrupt window upload after the UI said offline.
      if (policy !== undefined) yield* session.set(policy.offlineKey, "1")
      yield* FiberHandle.clear(connection)
      yield* SubscriptionRef.update(sync, (value) => ({
        ...value,
        wantsOnline: false,
      }))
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
  /**
   * Stop the transport without recording manual offline intent. A sign-out
   * flush uses this instead of `disconnect` so it cannot make the next
   * sign-in silently stay offline.
   */
  const pause = controls.withPermit(FiberHandle.clear(connection))
  /**
   * Clear only this replica's manual offline marker and declare sync intent
   * online, without opening a transport. A confirmed viewer rebuild calls
   * this before replacing the activation, so the read-only replacement opens
   * and syncs normally. A later manual pause is a new user choice.
   */
  const resumeOnline = controls.withPermit(
    Effect.gen(function* () {
      if (policy !== undefined) yield* session.remove(policy.offlineKey)
      yield* SubscriptionRef.update(sync, (value) => ({
        ...value,
        wantsOnline: true,
      }))
    }).pipe(
      Effect.catchTag("KeyValueStoreError", (error) =>
        Effect.logWarning("could not clear manual offline intent", error),
      ),
    ),
  )
  const countPending = Effect.gen(function* () {
    const { remoteId } = yield* SubscriptionRef.get(diagnostics)
    if (remoteId === undefined) return undefined
    const decodedRemoteId = yield* decodeRemoteId(remoteId)
    return (yield* inspectPendingEntries(journal, decodedRemoteId)).length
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
    const now = yield* Clock.currentTimeMillis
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
  if (offlineOnOpen)
    yield* SubscriptionRef.update(sync, (value) => ({
      ...value,
      wantsOnline: false,
    }))
  else if (!gated) yield* connect
  // A gated replica waits for a resolved access decision, which calls
  // setAccessAllowed and starts the transport only when uploads are safe.
  return {
    sync,
    diagnostics,
    connect,
    disconnect,
    setAccessAllowed,
    pause,
    resumeOnline,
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
