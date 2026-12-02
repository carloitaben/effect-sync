import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog, EventLogRemote } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import type * as RpcClient from "effect/rpc/RpcClient"
import type * as Stream from "effect/Stream"

export interface ReplicaScope {
  readonly serverUrl: string
  readonly userId: string
}

export interface ReplicaAddress {
  /** Physical journal database. Never use this as an EventLog store ID. */
  readonly database: string
  readonly remoteIdKey: string
  readonly offlineKey: string
  readonly discardKey: string
}

/** Resolves every browser-local address for one account and logical replica database. */
export const resolveReplicaAddress = (
  database: string,
  scope: ReplicaScope,
): ReplicaAddress =>
  replicaAddressForDatabase(
    `account:${JSON.stringify([scope.serverUrl, scope.userId])}:${database}`,
  )

/** Reconstructs all metadata keys from an already-resolved physical database. */
export const replicaAddressForDatabase = (
  database: string,
): ReplicaAddress => ({
  database,
  remoteIdKey: `eventlog-remote-id:${database}`,
  offlineKey: `eventlog-offline:${database}`,
  discardKey: `eventlog-discard:${database}`,
})

export class IdentityLockUnavailable extends Data.TaggedError(
  "IdentityLockUnavailable",
)<{
  readonly account: string
  readonly cause?: unknown
}> {}

/** Environment-specific storage, transport, and durable-journal recovery. */
export interface ReplicaPlatform {
  /** Account-bound resolver; account runtime replaces the unscoped default. */
  readonly resolveAddress: (database: string) => ReplicaAddress
  readonly journal: (
    database: string,
  ) => Layer.Layer<EventJournal.EventJournal, unknown>
  readonly remote: (
    hooks: RpcClient.ConnectionHooks["Service"],
  ) => Layer.Layer<EventLogRemote.EventLogRemote, unknown, EventLog.Registry>
  readonly registerIdentity: (
    userId: string,
    identity: EventLog.Identity["Service"],
  ) => Effect.Effect<void, unknown>
  /** Cross-instance/cross-tab exclusive section for persistent account identity initialization. */
  readonly withIdentityLock: <A, E>(
    account: string,
    effect: Effect.Effect<A, E>,
  ) => Effect.Effect<A, E | IdentityLockUnavailable>
  readonly persistent: Layer.Layer<KeyValueStore.KeyValueStore>
  readonly session: Layer.Layer<KeyValueStore.KeyValueStore>
  readonly recoveryHints: Stream.Stream<void>
}

/** Account-scoped platform capabilities shared by replica definitions. */
export interface AccountReplicaPlatform extends Omit<
  ReplicaPlatform,
  "remote"
> {
  /** Directory reads must not run replica startup recovery side effects. */
  readonly directoryJournal: ReplicaPlatform["journal"]
  readonly protocol: (
    hooks: RpcClient.ConnectionHooks["Service"],
  ) => Layer.Layer<RpcClient.Protocol>
  readonly remote: (
    hooks: RpcClient.ConnectionHooks["Service"],
    protocol: RpcClient.Protocol["Service"],
  ) => Layer.Layer<EventLogRemote.EventLogRemote, unknown, EventLog.Registry>
}
