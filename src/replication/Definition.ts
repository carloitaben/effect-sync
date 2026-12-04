import { EventLog } from "effect/eventlog"
import type { EventGroup } from "effect/eventlog"
import * as Layer from "effect/Layer"
import type * as Model from "./Model.ts"
import * as Mutation from "./Mutation.ts"
import type * as Query from "./Query.ts"

const indexed = <A extends { readonly name: string }>(
  kind: string,
  values: ReadonlyArray<A>,
) => {
  const byName = new Map<string, A>()
  for (const value of values) {
    if (byName.has(value.name))
      throw new Error(`Duplicate ${kind} name: ${value.name}`)
    byName.set(value.name, value)
  }
  return byName
}

export function make<
  const Version extends number,
  const Models extends ReadonlyArray<Model.Any>,
  const Mutations extends ReadonlyArray<Mutation.Any>,
  const Queries extends ReadonlyArray<Query.Any> = readonly [],
>(options: {
  readonly version: Version
  readonly models: Models
  readonly mutations: Mutations
  readonly queries?: Queries
}): {
  readonly version: Version
  readonly models: Models
  readonly mutations: Mutations
  readonly queries: Queries
  readonly modelByName: ReadonlyMap<string, Models[number]>
  readonly mutationByName: ReadonlyMap<string, Mutations[number]>
  readonly queryByName: ReadonlyMap<string, Queries[number]>
}
export function make(options: {
  readonly version: number
  readonly models: ReadonlyArray<Model.Any>
  readonly mutations: ReadonlyArray<Mutation.Any>
  readonly queries?: ReadonlyArray<Query.Any>
}) {
  const models = Object.freeze([...options.models])
  const mutations = Object.freeze([...options.mutations])
  const queries = Object.freeze([...(options.queries ?? [])])
  return Object.freeze({
    version: options.version,
    models,
    mutations,
    queries,
    modelByName: indexed("model", models),
    mutationByName: indexed("mutation", mutations),
    queryByName: indexed("query", queries),
  })
}

/** One native group per event-backed mutation; no second event inventory. */
export const eventLogSchema = <
  M extends { readonly eventGroup: EventGroup.Any },
>(definition: {
  readonly mutations: ReadonlyArray<M>
}) =>
  EventLog.schema(
    ...definition.mutations.map(
      (mutation): M["eventGroup"] => mutation.eventGroup,
    ),
  )

/** Install the native groups. The resulting layer requires every mutation handler. */
export const eventLogHandlers = <
  M extends { readonly nativeLayer: Layer.Layer<never, unknown, unknown> },
>(definition: {
  readonly mutations: ReadonlyArray<M>
}) =>
  Layer.mergeAll(
    Layer.empty,
    ...definition.mutations.map(
      // The generic constraint is broad; this indexed access keeps each layer's channels.
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
      (mutation): M["nativeLayer"] => mutation.nativeLayer,
    ),
  )

/** Install browser registrations with their native execution wrapper. */
export const clientEventLogHandlers = <
  M extends {
    readonly clientNativeLayer: Layer.Layer<never, unknown, unknown>
  },
>(definition: {
  readonly mutations: ReadonlyArray<M>
}) =>
  Layer.mergeAll(
    Layer.empty,
    ...definition.mutations.map(
      // Generic constraint is broad; indexed access preserves each native layer's channels.
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
      (mutation): M["clientNativeLayer"] => mutation.clientNativeLayer,
    ),
  )
