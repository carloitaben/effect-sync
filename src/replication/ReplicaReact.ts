import { useAtom, useAtomValue } from "@effect/atom-react"
import type * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import type * as SubscriptionRef from "effect/SubscriptionRef"
import { useMemo } from "react"
import type * as Mutation from "./Mutation.ts"
import type * as Query from "./Query.ts"
import type * as ReplicaAtom from "./ReplicaAtom.ts"

/**
 * Reads one query from a definition-bound replica surface. The operation is
 * limited to the definition's declared queries and keeps its typed payload and
 * result.
 */
export const useReplicaQuery = <Q extends Query.Any, E>(options: {
  readonly bound: ReplicaAtom.QuerySurface<Q, E>
  readonly query: Q
  readonly payload: Q["payloadSchema"]["Type"]
}): AsyncResult.AsyncResult<
  Q["successSchema"]["Type"],
  ReplicaAtom.QueryError<Q, E>
> => useAtomValue(options.bound.query(options.query)(options.payload))

/**
 * Reads one command from a definition-bound replica surface. The writable
 * command atom is stable for the bound graph and operation so a re-render does
 * not start a new command.
 */
export const useReplicaCommand = <
  M extends Mutation.Any,
  E,
  Services,
>(options: {
  readonly bound: ReplicaAtom.CommandSurface<M, E, Services>
  readonly mutation: M
}) => {
  const atom = useMemo(
    () => options.bound.mutation(options.mutation),
    [options.bound, options.mutation],
  )
  return useAtom(atom)
}

/**
 * Subscribes to a SubscriptionRef through an Atom in the current React registry
 * and returns its current value.
 */
export const useSubscriptionRef = <A>(
  ref: SubscriptionRef.SubscriptionRef<A>,
): A => useAtomValue(useMemo(() => Atom.subscriptionRef(ref), [ref]))
