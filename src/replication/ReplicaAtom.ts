import type * as Duration from "effect/Duration"
import * as Effect from "effect/Effect"
import * as Equal from "effect/Equal"
import type { EventLogMessage } from "effect/eventlog"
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

type SpaceId = EventLogMessage.StoreId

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
  layer: Layer.Layer<
    BrowserReplica.Service | Services,
    E,
    AtomRegistry.AtomRegistry | Reactivity.Reactivity
  >,
  options?: {
    readonly factory?: Atom.RuntimeFactory
    readonly idleTTL?: Duration.Input
    readonly owner?: () => Atom.Atom<unknown>
  },
) => {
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
    const successEquivalence = Schema.toEquivalence(definition.successSchema)
    /**
     * Suppress only equivalent successes. Failures, tag transitions, and
     * waiting changes always notify, so a failed read can never be hidden by a
     * previous success or a stale `previousSuccess`.
     */
    const equal = (
      current: AsyncResult.AsyncResult<unknown, unknown>,
      next: AsyncResult.AsyncResult<unknown, unknown>,
    ): boolean =>
      current._tag === "Success" &&
      next._tag === "Success" &&
      current.waiting === next.waiting &&
      successEquivalence(current.value, next.value)

    const observed = runtime
      .atom(
        Stream.unwrap(
          BrowserReplica.Service.use((replica) =>
            Effect.map(replica.space(spaceId), (space) =>
              // The observed effect is the actual query, wrapped so a failed
              // read is a value. A keyed implementation registers its keys in
              // the journal's own registry before this effect first runs; an
              // unregistered query keeps the coarse `changes` fallback.
              space.observe(
                definition,
                payload,
                // The family erases individual query payloads and errors.
                // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
                Effect.exit(replica.query(definition, payload)),
              ),
            ),
          ),
        ),
      )
      .pipe(
        Atom.map(AsyncResult.flatMap(AsyncResult.fromExit)),
        Atom.withEquality(equal),
      )
    const owned = view(observed)
    return options?.idleTTL === undefined
      ? owned
      : owned.pipe(Atom.setIdleTTL(options.idleTTL))
  })

  function query<Q extends Query.Any>(
    spaceId: SpaceId,
    definition: Q,
  ): (
    payload: Q["payloadSchema"]["Type"],
  ) => Atom.Atom<
    AsyncResult.AsyncResult<
      Q["successSchema"]["Type"],
      | E
      | BrowserReplica.UnknownSpace
      | BrowserReplica.UnknownOperation
      | Q["errorSchema"]["Type"]
      | import("effect/Cause").NoSuchElementError
    >
  >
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
    type Failure =
      | E
      | BrowserReplica.UnknownSpace
      | BrowserReplica.UnknownOperation
      | Mutation.Rejection<M>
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

  return { factory, runtime, query, mutation, view }
}
