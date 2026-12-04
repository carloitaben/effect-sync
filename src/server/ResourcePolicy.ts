import * as Effect from "effect/Effect"
import type {
  ReplicaEntry,
  ReplicaResource,
} from "../replication/ReplicaDescriptor.ts"

export interface ResourcePolicy<E = never> {
  readonly exists: (id: string) => Effect.Effect<boolean, E>
  readonly authorizeRead: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean, E>
  readonly authorizeWrite: (
    publicKey: string,
    id: string,
  ) => Effect.Effect<boolean, E>
}

interface ResourceContract<R> {
  readonly descriptor: {
    readonly resource: ReplicaResource
    readonly validateEntry: (
      entry: ReplicaEntry,
      resourceKey: string,
    ) => Effect.Effect<boolean, never, R>
  }
}

/** Route policy by the same resource keys as the wire contract. Ambiguity denies access. */
export const makeResourcePolicy = <K extends string, R, E = never>(
  contracts: Readonly<Record<K, ResourceContract<R>>>,
  policies: { readonly [P in K]: ResourcePolicy<E> },
) => {
  const resolve = (storeId: string) => {
    let target: { readonly name: K; readonly id: string } | undefined
    for (const name in contracts) {
      if (!Object.hasOwn(contracts, name)) continue
      const id = contracts[name].descriptor.resource.parse(storeId)
      if (id === undefined) continue
      if (target !== undefined) return undefined
      target = { name, id }
    }
    return target
  }
  return {
    exists: (storeId: string) => {
      const target = resolve(storeId)
      return target === undefined
        ? Effect.succeed(false)
        : policies[target.name].exists(target.id)
    },
    authorizeRead: (publicKey: string, storeId: string) => {
      const target = resolve(storeId)
      return target === undefined
        ? Effect.succeed(false)
        : policies[target.name].authorizeRead(publicKey, target.id)
    },
    authorizeWrite: (
      publicKey: string,
      storeId: string,
      entries: ReadonlyArray<ReplicaEntry>,
    ) => {
      const target = resolve(storeId)
      if (target === undefined) return Effect.succeed(false)
      const { name, id } = target
      return Effect.flatMap(
        Effect.forEach(entries, (entry) =>
          contracts[name].descriptor.validateEntry(entry, id),
        ),
        (valid) =>
          valid.every(Boolean)
            ? policies[name].authorizeWrite(publicKey, id)
            : Effect.succeed(false),
      )
    },
  }
}
