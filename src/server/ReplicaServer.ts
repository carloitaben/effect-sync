import * as Effect from "effect/Effect"
import type { EventGroup } from "effect/eventlog"
import type {
  ReplicaDescriptor,
  ReplicaEntry,
  ReplicaResource,
} from "../replication/ReplicaDescriptor.ts"

export interface ReplicaServerApi<Requirements> {
  readonly authorizeRead: (
    publicKey: string,
    storeId: string,
  ) => Effect.Effect<boolean>
  readonly authorizeWrite: (
    publicKey: string,
    storeId: string,
    entries: ReadonlyArray<ReplicaEntry>,
  ) => Effect.Effect<boolean, never, Requirements>
  readonly exists: (storeId: string) => Effect.Effect<boolean>
}

interface ReplicaServerRegistrationBase<Requirements> {
  readonly descriptor: { readonly resource: ReplicaResource }
  readonly validateEntries: (
    resourceKey: string,
    entries: ReadonlyArray<ReplicaEntry>,
  ) => Effect.Effect<boolean, never, Requirements>
  readonly exists: (id: string) => Effect.Effect<boolean>
  readonly authorizeRead: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean>
  readonly authorizeWrite: (
    publicKey: string,
    id: string,
    entries: ReadonlyArray<ReplicaEntry>,
  ) => Effect.Effect<boolean>
}

export interface ReplicaServerRegistration<
  Group extends EventGroup.AnyWithProps,
  Requirements = EventGroup.ServicesServer<Group>,
> extends ReplicaServerRegistrationBase<Requirements> {
  readonly descriptor: ReplicaDescriptor<Group>
  readonly validateEntries: (
    resourceKey: string,
    entries: ReadonlyArray<ReplicaEntry>,
  ) => Effect.Effect<boolean, never, Requirements>
}

type ReplicaServerTarget<Registration> = {
  readonly registration: Registration
  readonly id: string
}

export const makeReplicaServer = <
  const Registrations extends ReadonlyArray<
    ReplicaServerRegistrationBase<Requirements>
  >,
  Requirements = never,
>(
  registrations: Registrations,
) => {
  type Registration = Registrations[number]
  const resolve = (
    storeId: string,
  ): ReplicaServerTarget<Registration> | undefined => {
    let match: ReplicaServerTarget<Registration> | undefined
    for (const registration of registrations) {
      const id = registration.descriptor.resource.parse(storeId)
      if (id === undefined) continue
      if (match !== undefined) return undefined
      match = { registration, id } as ReplicaServerTarget<Registration>
    }
    return match
  }
  return {
    resolve,
    registrations,
    authorizeRead: (
      publicKey: string,
      storeId: string,
    ): Effect.Effect<boolean> => {
      const target = resolve(storeId)
      return target === undefined
        ? Effect.succeed(false)
        : target.registration.authorizeRead(publicKey, target.id)
    },
    authorizeWrite: (
      publicKey: string,
      storeId: string,
      entries: ReadonlyArray<ReplicaEntry>,
    ): Effect.Effect<boolean, never, Requirements> => {
      const target = resolve(storeId)
      return target === undefined
        ? Effect.succeed(false)
        : Effect.flatMap(
            target.registration.validateEntries(target.id, entries),
            (valid) =>
              valid
                ? target.registration.authorizeWrite(
                    publicKey,
                    target.id,
                    entries,
                  )
                : Effect.succeed(false),
          )
    },
    exists: (storeId: string): Effect.Effect<boolean> => {
      const target = resolve(storeId)
      return target === undefined
        ? Effect.succeed(false)
        : target.registration.exists(target.id)
    },
  }
}

export const makeReplicaServerWithRequirements =
  <Requirements>() =>
  <
    const Registrations extends ReadonlyArray<
      ReplicaServerRegistrationBase<Requirements>
    >,
  >(
    registrations: Registrations,
  ) =>
    makeReplicaServer<Registrations, Requirements>(registrations)
