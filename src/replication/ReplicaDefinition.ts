import * as Effect from "effect/Effect"
import {
  EventGroup,
  EventJournal,
  EventLog,
  EventLogMessage,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import type { ReplicaDescriptor } from "./ReplicaDescriptor.ts"
import type { ConnectionPolicy } from "./SyncStatus.ts"

export interface ReplicaDefinitionRuntime {
  /** Serialize native live handlers with replay, then record successful application. */
  readonly handle: <A, E, R>(
    entry: EventJournal.Entry,
    effect: Effect.Effect<A, E, R>,
    event?: ReplicaEvent,
  ) => Effect.Effect<A, E, R>
  readonly identity: EventLog.Identity["Service"]
  readonly database: string
  readonly storeId: ReturnType<typeof EventLogMessage.StoreId.make>
}

export interface ReplicaEvent {
  readonly event: string
  readonly summary: string
}

export interface ReplicaDefinition<
  Args,
  Group extends EventGroup.AnyWithProps,
  Services,
  E = never,
  R = EventLog.EventLog | EventLog.Registry,
> {
  readonly descriptor: ReplicaDescriptor<Group>
  readonly resourceKey: (args: Args) => string
  readonly userId: (args: Args) => string
  readonly identityStorageKey: (args: Args) => string
  /** Per-instance layer for event handlers and all domain services. */
  readonly layer: (
    args: Args,
    runtime: ReplicaDefinitionRuntime,
  ) => Layer.Layer<
    EventGroup.ToService<Group> | Services,
    E,
    R | EventLog.EventLog | EventLog.Registry
  >
  readonly compaction: Layer.Layer<never, never, EventLog.Registry>
  /** Compactors used only to build the initial projection, never for remote import. */
  readonly coldReplayCompaction?: Layer.Layer<never, never, EventLog.Registry>
  readonly syncPolicy:
    | { readonly _tag: "AlwaysOnline" }
    | {
        readonly _tag: "Controlled"
        readonly policy: (args: Args) => ConnectionPolicy
      }
}

export const make = <
  Args,
  Group extends EventGroup.AnyWithProps,
  Services,
  E = never,
  R = EventLog.EventLog | EventLog.Registry,
>(definition: {
  readonly descriptor: ReplicaDescriptor<Group>
  readonly resourceKey: (args: Args) => string
  readonly userId: (args: Args) => string
  readonly identityStorageKey: (args: Args) => string
  readonly layer: (
    args: Args,
    runtime: ReplicaDefinitionRuntime,
  ) => Layer.Layer<
    EventGroup.ToService<Group> | Services,
    E,
    R | EventLog.EventLog | EventLog.Registry
  >
  readonly compaction: Layer.Layer<never, never, EventLog.Registry>
  readonly coldReplayCompaction?: Layer.Layer<never, never, EventLog.Registry>
  readonly syncPolicy?: ReplicaDefinition<
    Args,
    Group,
    Services,
    E,
    R
  >["syncPolicy"]
}): ReplicaDefinition<Args, Group, Services, E, R> =>
  Object.freeze({
    ...definition,
    syncPolicy: definition.syncPolicy ?? ({ _tag: "AlwaysOnline" } as const),
  })
