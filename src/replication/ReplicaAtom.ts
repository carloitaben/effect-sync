import type { NoSuchElementError } from "effect/Cause"
import type * as Duration from "effect/Duration"
import * as Effect from "effect/Effect"
import * as Equal from "effect/Equal"
import type { EventJournal, EventLogMessage } from "effect/eventlog"
import * as Hash from "effect/Hash"
import type * as Layer from "effect/Layer"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import type * as Reactivity from "effect/reactivity/Reactivity"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import * as BrowserReplica from "./BrowserReplica.ts"
import type * as Mutation from "./Mutation.ts"
import type * as Query from "./Query.ts"

export type SpaceId = EventLogMessage.StoreId

/** The Layer a graph binds: one runtime resource plus its services. */
export type ReplicaAtomLayer<E, Services> = Layer.Layer<
  BrowserReplica.Service | Services,
  E,
  AtomRegistry.AtomRegistry | Reactivity.Reactivity
>

export type QueryError<Q extends Query.Any, E> =
  | E
  | BrowserReplica.UnknownSpace
  | BrowserReplica.UnknownOperation
  | Q["errorSchema"]["Type"]
  | NoSuchElementError

export type CommandError<M extends Mutation.Any, E> =
  | E
  | BrowserReplica.UnknownSpace
  | BrowserReplica.UnknownOperation
  | Mutation.Rejection<M>
  | EventJournal.EventJournalError

export type QueryAtom<Q extends Query.Any, E> = Atom.Atom<
  AsyncResult.AsyncResult<Q["successSchema"]["Type"], QueryError<Q, E>>
>

export type CommandAtom<M extends Mutation.Any, E> = Atom.Writable<
  AsyncResult.AsyncResult<Mutation.Success<M>, CommandError<M, E>>,
  Mutation.Payload<M> | Atom.Reset | Atom.Interrupt
>

export interface QuerySurface<Q extends Query.Any, E> {
  readonly query: <D extends Q>(
    operation: D,
  ) => (payload: D["payloadSchema"]["Type"]) => QueryAtom<D, E>
}

export interface CommandSurface<M extends Mutation.Any, E, Services = never> {
  readonly mutation: <D extends M>(
    operation: D,
    /** Local observation after the native write has durably succeeded. */
    onSuccess?: (
      value: Mutation.Success<D>,
    ) => Effect.Effect<void, never, Services>,
  ) => CommandAtom<D, E>
}

/** A graph narrowed to the operations one definition declares for one store. */
export interface Bound<
  Q extends Query.Any,
  M extends Mutation.Any,
  E = never,
  Services = never,
>
  extends QuerySurface<Q, E>, CommandSurface<M, E, Services> {
  readonly spaceId: SpaceId
}

/**
 * The built graph plus its definition-scoped query/command surface. Binding a
 * definition keeps the runtime so a mounted selector or command retains it.
 */
export type BoundGraph<
  Q extends Query.Any,
  M extends Mutation.Any,
  E,
  Services,
> = Omit<Graph<E, Services>, "query" | "mutation" | "bind"> &
  Bound<Q, M, E, Services>

export interface Graph<E, Services = never> {
  readonly factory: Atom.RuntimeFactory
  readonly runtime: Atom.AtomRuntime<BrowserReplica.Service | Services, E>
  readonly query: <Q extends Query.Any>(
    spaceId: SpaceId,
    definition: Q,
  ) => (payload: Q["payloadSchema"]["Type"]) => QueryAtom<Q, E>
  readonly mutation: <M extends Mutation.Any>(
    spaceId: SpaceId,
    definition: M,
    onSuccess?: (
      value: Mutation.Success<M>,
    ) => Effect.Effect<void, never, Services>,
  ) => CommandAtom<M, E>
  readonly view: <A>(atom: Atom.Atom<A>) => Atom.Atom<A>
  readonly bind: <Q extends Query.Any, M extends Mutation.Any>(
    spaceId: SpaceId,
    definition: {
      readonly queries: ReadonlyArray<Q>
      readonly mutations: ReadonlyArray<M>
    },
  ) => BoundGraph<Q, M, E, Services>
}

/**
 * A graph family with strong retention while its runtime is reachable.
 * `Atom.family` holds results weakly, so a mounted selector or command would
 * otherwise let a second lookup rebuild a fresh runtime.
 */
export const family = <Key, G extends { readonly runtime: Atom.Atom<unknown> }>(
  make: (key: Key) => G,
): ((key: Key) => G) => {
  const owners = new WeakMap<Atom.Atom<unknown>, G>()
  return Atom.family((key: Key) => {
    const graph = make(key)
    owners.set(graph.runtime, graph)
    return graph
  })
}

class QueryKey implements Equal.Equal {
  constructor(
    readonly spaceId: SpaceId,
    readonly definition: Query.Any,
    readonly payload: unknown,
  ) {}

  [Equal.symbol](other: unknown): boolean {
    return (
      other instanceof QueryKey &&
      this.spaceId === other.spaceId &&
      this.definition === other.definition &&
      Equal.equals(this.payload, other.payload)
    )
  }

  [Hash.symbol](): number {
    return Hash.combine(Hash.string(this.spaceId))(
      Hash.combine(Hash.hash(this.definition))(Hash.hash(this.payload)),
    )
  }
}

export const make = <E, Services = never>(
  layer: ReplicaAtomLayer<E, Services>,
  options?: {
    readonly factory?: Atom.RuntimeFactory
    readonly idleTTL?: Duration.Input
    readonly owner?: () => Atom.Atom<unknown>
  },
): Graph<E, Services> => {
  const factory = options?.factory ?? Atom.runtime
  const runtime = factory(layer)
  const owner = options?.owner
  const view = <A>(atom: Atom.Atom<A>): Atom.Atom<A> =>
    owner === undefined
      ? atom
      : Atom.make((get) => {
          get(owner())
          return get(atom)
        })

  const queries = Atom.family(({ spaceId, definition, payload }: QueryKey) => {
    const observed = runtime
      .atom(
        Stream.unwrap(
          BrowserReplica.Service.use((replica) =>
            Effect.map(replica.space(spaceId), (space) =>
              // Changes starts with the current projection, so there is no gap
              // between the initial read and starting to observe invalidations.
              space.changes.pipe(
                // The family erases individual query payloads and errors.
                Stream.mapEffect(() =>
                  // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
                  Effect.exit(replica.query(definition, payload)),
                ),
              ),
            ),
          ),
        ),
      )
      .pipe(Atom.map(AsyncResult.flatMap(AsyncResult.fromExit)))
    const owned = view(observed)
    return options?.idleTTL === undefined
      ? owned
      : owned.pipe(Atom.setIdleTTL(options.idleTTL))
  })

  function query<Q extends Query.Any>(
    spaceId: SpaceId,
    definition: Q,
  ): (payload: Q["payloadSchema"]["Type"]) => QueryAtom<Q, E>
  function query(spaceId: SpaceId, definition: Query.Any) {
    return (payload: unknown) =>
      queries(new QueryKey(spaceId, definition, payload))
  }

  const mutation = <M extends Mutation.Any>(
    spaceId: SpaceId,
    definition: M,
    /** Local observation after the native write has durably succeeded. */
    onSuccess?: (
      value: Mutation.Success<M>,
    ) => Effect.Effect<void, never, Services>,
  ) => {
    type Payload = Mutation.Payload<M>
    type Success = Mutation.Success<M>
    type Failure = CommandError<M, E>
    type LatestCommand = {
      readonly id: symbol
      readonly atom: Atom.AtomResultFn<Payload, Success, Failure>
      readonly pending: boolean
    }
    const registryAtom = Atom.make(Effect.service(AtomRegistry.AtomRegistry))
    const latest = Atom.make<LatestCommand | null>(null)

    return Atom.writable<
      AsyncResult.AsyncResult<Success, Failure>,
      Payload | Atom.Reset | Atom.Interrupt
    >(
      (get) => {
        if (owner) get(owner())
        const command = get(latest)
        if (command === null) return AsyncResult.initial()
        return command.pending
          ? AsyncResult.initial<Success, Failure>(true)
          : get(command.atom)
      },
      (ctx, payload) => {
        if (payload === Atom.Reset) {
          ctx.set(latest, null)
          ctx.refreshSelf()
          return
        }
        if (payload === Atom.Interrupt) {
          const command = ctx.get(latest)
          if (command !== null) {
            ctx.set(command.atom, Atom.Interrupt)
            ctx.set(latest, null)
            ctx.refreshSelf()
          }
          return
        }
        const registryResult = ctx.get(registryAtom)
        if (registryResult._tag !== "Success") {
          throw new Error("AtomRegistry was not available at command write")
        }
        const id = Symbol()
        let command!: Atom.AtomResultFn<Payload, Success, Failure>
        let release!: () => void
        const releaseOwner = owner
          ? registryResult.value.mount(owner())
          : undefined
        command = Atom.fn<Payload>()((value) =>
          Effect.gen(function* () {
            yield* Effect.yieldNow
            const exit = yield* Effect.exit(
              Effect.gen(function* () {
                yield* Atom.mount(runtime)
                const context = yield* Atom.getResult(runtime, {
                  suspendOnWaiting: true,
                })
                return yield* BrowserReplica.Service.use((replica) =>
                  Effect.flatMap(replica.space(spaceId), (space) =>
                    space
                      .mutate(definition, value)
                      .pipe(
                        Effect.tap(
                          (success) => onSuccess?.(success) ?? Effect.void,
                        ),
                      ),
                  ),
                ).pipe(Effect.provideContext(context))
              }),
            )
            const current = yield* Atom.get(latest)
            if (current?.id === id) {
              yield* Atom.set(latest, { ...current, pending: false })
            }
            if (exit._tag === "Failure")
              return yield* Effect.failCause(exit.cause)
            return exit.value
          }).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                release()
                releaseOwner?.()
              }),
            ),
          ),
        )
        try {
          release = registryResult.value.mount(command)
          ctx.set(latest, { id, atom: command, pending: true })
          ctx.set(command, payload)
          ctx.refreshSelf()
        } catch (error) {
          release?.()
          releaseOwner?.()
          throw error
        }
      },
    )
  }

  const bind = <Q extends Query.Any, M extends Mutation.Any>(
    spaceId: SpaceId,
    _definition: {
      readonly queries: ReadonlyArray<Q>
      readonly mutations: ReadonlyArray<M>
    },
  ): BoundGraph<Q, M, E, Services> => ({
    factory,
    runtime,
    view,
    spaceId,
    query: <D extends Q>(operation: D) => query(spaceId, operation),
    mutation: <D extends M>(
      operation: D,
      onSuccess?: (
        value: Mutation.Success<D>,
      ) => Effect.Effect<void, never, Services>,
    ) => mutation(spaceId, operation, onSuccess),
  })

  return { factory, runtime, query, mutation, view, bind }
}

export interface RegisterOptions<Key, E, Services> {
  /**
   * Canonical key codec. Structurally equal keys must encode to the same
   * string, because the encoded value is the family key that keeps one graph
   * per account/resource.
   */
  readonly key: Schema.Codec<Key, string, never, never>
  readonly layer: (key: Key) => ReplicaAtomLayer<E, Services>
  readonly spaceId: (key: Key) => SpaceId
  readonly factory?: Atom.RuntimeFactory
  readonly idleTTL?: Duration.Input
  readonly owner?: () => Atom.Atom<unknown>
}

/**
 * Registers one definition-bound store graph per canonical key. A second lookup
 * with a structurally equal key returns the same bound graph, runtime, and
 * query atoms while the runtime is reachable, so separate selectors cannot
 * build a second runtime for the same account/resource.
 *
 * The caller supplies only the key codec, the native layer, and the store id;
 * the returned `at(key)` is the definition-scoped surface for that key.
 */
export const register = <
  const Definition extends {
    readonly queries: ReadonlyArray<Query.Any>
    readonly mutations: ReadonlyArray<Mutation.Any>
  },
  Key,
  E,
  Services = never,
>(
  definition: Definition,
  options: RegisterOptions<Key, E, Services>,
): {
  readonly at: (
    key: Key,
  ) => BoundGraph<
    Definition["queries"][number],
    Definition["mutations"][number],
    E,
    Services
  >
} => {
  const encodeKey = Schema.encodeSync(options.key)
  const decodeKey = Schema.decodeSync(options.key)
  const bound = family((rawKey: string) => {
    const key = decodeKey(rawKey)
    return make(options.layer(key), options).bind(
      options.spaceId(key),
      definition,
    )
  })
  return { at: (key: Key) => bound(encodeKey(key)) }
}
