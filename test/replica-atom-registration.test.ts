import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { expectTypeOf } from "vitest"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Definition from "../src/replication/Definition.ts"
import * as Mutation from "../src/replication/Mutation.ts"
import * as Query from "../src/replication/Query.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import * as ReplicaDescriptor from "../src/replication/ReplicaDescriptor.ts"
import { check, eventually } from "./harness.ts"
import { platformFor } from "./persistent/harness.ts"

const CounterKey = Schema.Struct({
  accountId: Schema.String,
  resource: Schema.String,
})
type CounterKey = typeof CounterKey.Type
/** Canonical key: two structurally equal keys encode to the same family key. */
const CounterKeyJson = Schema.fromJsonString(CounterKey)

class CannotOpen extends Schema.TaggedError<
  CannotOpen,
  { readonly brand: unique symbol }
>()("CannotOpen", {}) {}

class InvalidIncrement extends Schema.TaggedError<
  InvalidIncrement,
  { readonly amount: Schema.Finite }
>()("InvalidIncrement", { amount: Schema.Finite }) {}

/** Retry signal for `waitSuccess`: the atom has not settled to success yet. */
class AtomNotReady extends Schema.TaggedError<AtomNotReady, {}>()(
  "ReplicaAtomRegistrationTest/AtomNotReady",
  {},
) {}

/** Declared dependency of a layer that the registration must not leak. */
class CounterLabel extends Context.Service<CounterLabel, string>()(
  "ReplicaAtomRegistrationTest/CounterLabel",
) {}

/** Tiny in-memory projection owned by the supplied layer. */
class Counter extends Context.Service<
  Counter,
  SubscriptionRef.SubscriptionRef<number>
>()("ReplicaAtomRegistrationTest/Counter") {}

const ReadTotal = Query.make("ReadTotal", { success: Schema.Finite })
const Increment = Mutation.make("Increment.v1", {
  version: 1,
  event: {
    tag: "Increment.v1",
    primaryKey: () => "total",
    payload: Schema.Finite,
    success: Schema.Finite,
    error: InvalidIncrement,
  },
})
const CounterDefinition = Definition.make({
  version: 1,
  models: [],
  mutations: [Increment],
  queries: [ReadTotal],
})

/** Not part of the definition; the bound surface must reject it. */
const ForeignQuery = Query.make("ForeignQuery", { success: Schema.String })
const ForeignMutation = Mutation.make("ForeignMutation.v1", {
  version: 1,
  event: {
    tag: "ForeignMutation.v1",
    primaryKey: () => "foreign",
    payload: Schema.String,
    success: Schema.String,
    error: Schema.Never,
  },
})

const countersResource = ReplicaDescriptor.prefixedStore("counter")

const handlerLayer = (initial: number) => {
  const store = Layer.effect(Counter, SubscriptionRef.make(initial))
  return Layer.merge(
    ReadTotal.toLayer(
      Effect.map(Counter, (counter) => () => SubscriptionRef.get(counter)),
    ),
    Increment.toLayer(
      Effect.map(
        Counter,
        (counter) =>
          ({ payload }) =>
            payload < 0
              ? Effect.fail(new InvalidIncrement({ amount: payload }))
              : SubscriptionRef.update(
                  counter,
                  (total) => total + payload,
                ).pipe(Effect.as(payload * 2)),
      ),
    ),
  ).pipe(Layer.provideMerge(store))
}

const replicaLayer = <E, R>(
  owner: Layer.Layer<BrowserReplica.Owner, E, R>,
  initial: number,
) =>
  BrowserReplica.layer(
    BrowserReplica.accountResource(owner, {
      name: "counters",
      resource: countersResource,
      compaction: Layer.empty,
    }),
    {
      name: "counters",
      definition: CounterDefinition,
      handlers: handlerLayer(initial),
      // Observe the local total after each native write, like a projection.
      changes: Effect.map(Counter, (counter) =>
        Stream.concat(
          Stream.make(undefined),
          SubscriptionRef.changes(counter).pipe(Stream.map(() => undefined)),
        ),
      ),
    },
  )

const makeCounters = <E = never>(options?: {
  readonly initial?: number
  readonly owner?: (
    key: CounterKey,
    journal: EventJournal.EventJournal["Service"],
  ) => Layer.Layer<BrowserReplica.Owner, E, never>
}) => {
  const journals = new Map<string, EventJournal.EventJournal["Service"]>()
  const activations = { opened: 0, closed: 0 }
  const journalFor = (key: CounterKey) => {
    const database = countersResource.journalDatabase(key.accountId)
    const existing = journals.get(database)
    if (existing !== undefined) return existing
    const journal = Effect.runSync(EventJournal.makeMemory)
    journals.set(database, journal)
    return journal
  }
  const registration = ReplicaAtom.register(CounterDefinition, {
    key: CounterKeyJson,
    spaceId: (key: CounterKey) => countersResource.make(key.accountId),
    layer: (key: CounterKey) => {
      const owner =
        options?.owner?.(key, journalFor(key)) ??
        Layer.effect(
          BrowserReplica.Owner,
          Effect.acquireRelease(
            Effect.sync(() => {
              activations.opened += 1
              return BrowserReplica.Owner.of({
                userId: key.accountId,
                platform: platformFor(journalFor(key)),
              })
            }),
            () =>
              Effect.sync(() => {
                activations.closed += 1
              }),
          ),
        )
      return replicaLayer(owner, options?.initial ?? 0)
    },
  })
  return { registration, journalFor, activations }
}

const checkRegistrationTypes = () => {
  const owner = Layer.effect(
    BrowserReplica.Owner,
    Effect.succeed(
      BrowserReplica.Owner.of({
        userId: "types",
        platform: platformFor(Effect.runSync(EventJournal.makeMemory)),
      }),
    ),
  )
  const layer = replicaLayer(owner, 0)
  const { registration } = makeCounters()
  const bound = registration.at({ accountId: "alice", resource: "counter" })
  expectTypeOf(bound.runtime).toEqualTypeOf<
    Atom.AtomRuntime<Layer.Success<typeof layer>, Layer.Error<typeof layer>>
  >()
  expectTypeOf(bound.spaceId).toEqualTypeOf<ReplicaAtom.SpaceId>()
  expectTypeOf(bound.query(ReadTotal)(undefined)).toEqualTypeOf<
    ReplicaAtom.QueryAtom<typeof ReadTotal, Layer.Error<typeof layer>>
  >()
  expectTypeOf(bound.mutation(Increment)).toEqualTypeOf<
    ReplicaAtom.CommandAtom<typeof Increment, Layer.Error<typeof layer>>
  >()
  // The bound surface only accepts operations this definition declares.
  // @ts-expect-error ForeignQuery is not a counter query
  bound.query(ForeignQuery)
  // @ts-expect-error ForeignMutation is not a counter mutation
  bound.mutation(ForeignMutation)
  // The payload stays the declared event payload.
  // @ts-expect-error Increment takes a finite amount
  bound.mutation(Increment)("2")
  // A layer's service requirements are closed by the supplied layer, so an
  // onSuccess effect may not require an unprovided service.
  type OnSuccess = NonNullable<Parameters<typeof bound.mutation>[1]>
  expectTypeOf<
    () => Effect.Effect<void, never, CounterLabel>
  >().not.toMatchTypeOf<OnSuccess>()
  expectTypeOf<
    () => Effect.Effect<void, never, never>
  >().toMatchTypeOf<OnSuccess>()

  const failing = makeCounters<CannotOpen>({
    owner: () =>
      Layer.effect(BrowserReplica.Owner, Effect.fail(new CannotOpen())),
  })
  const failingLayer = replicaLayer(
    Layer.effect(BrowserReplica.Owner, Effect.fail(new CannotOpen())),
    0,
  )
  const failed = failing.registration.at({
    accountId: "bob",
    resource: "counter",
  })
  expectTypeOf(failed.query(ReadTotal)(undefined)).toEqualTypeOf<
    ReplicaAtom.QueryAtom<typeof ReadTotal, Layer.Error<typeof failingLayer>>
  >()
  expectTypeOf(failed.mutation(Increment)).toEqualTypeOf<
    ReplicaAtom.CommandAtom<typeof Increment, Layer.Error<typeof failingLayer>>
  >()

  // The layer must close its own requirements; no ambient service leaks into
  // the registration.
  const unclosed = replicaLayer(
    Layer.effect(
      BrowserReplica.Owner,
      Effect.map(CounterLabel, (label) =>
        BrowserReplica.Owner.of({
          userId: `unclosed:${label}`,
          platform: platformFor(Effect.runSync(EventJournal.makeMemory)),
        }),
      ),
    ),
    0,
  )
  expectTypeOf(unclosed).not.toMatchTypeOf<
    ReplicaAtom.ReplicaAtomLayer<never, never>
  >()
}
void checkRegistrationTypes

const settled = { suspendOnWaiting: true }

const waitSuccess = <A, E>(
  registry: AtomRegistry.AtomRegistry,
  atom: Atom.Atom<AsyncResult.AsyncResult<A, E>>,
) =>
  eventually(
    Effect.gen(function* () {
      const result = registry.get(atom)
      if (!AsyncResult.isSuccess(result)) {
        return yield* new AtomNotReady()
      }
      return result.value
    }),
  )

describe("definition-bound replica registration", () => {
  it("keys one bound graph, runtime, and query atom by canonical key", () => {
    const counters = makeCounters()
    const first = counters.registration.at({
      accountId: "alice",
      resource: "counter",
    })
    // A fresh literal with the same values encodes to the same family key.
    const second = counters.registration.at({
      resource: "counter",
      accountId: "alice",
    })
    expect(second).toBe(first)
    expect(second.runtime).toBe(first.runtime)
    expect(second.query(ReadTotal)(undefined)).toBe(
      first.query(ReadTotal)(undefined),
    )
    expect(second.mutation).toBe(first.mutation)
    expect(second.spaceId).toBe(first.spaceId)

    const otherAccount = counters.registration.at({
      accountId: "bob",
      resource: "counter",
    })
    expect(otherAccount).not.toBe(first)
    expect(otherAccount.runtime).not.toBe(first.runtime)
    expect(otherAccount.query(ReadTotal)(undefined)).not.toBe(
      first.query(ReadTotal)(undefined),
    )
    expect(
      counters.registration.at({ accountId: "alice", resource: "other" }),
    ).not.toBe(first)
  })

  it.live("shares one activated runtime per key and isolates other keys", () =>
    Effect.gen(function* () {
      const counters = makeCounters()
      const aliceKey = { accountId: "alice", resource: "counter" }
      const alice = counters.registration.at(aliceKey)
      const registry = AtomRegistry.make()
      yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()))

      const total = alice.query(ReadTotal)(undefined)
      registry.mount(total)
      const initialTotal = yield* waitSuccess(registry, total)
      expect(initialTotal).toBe(0)
      expect(counters.activations.opened).toBe(1)

      const increment = alice.mutation(Increment)
      registry.set(increment, 2)
      const firstWrite = yield* AtomRegistry.getResult(
        registry,
        increment,
        settled,
      )
      expect(firstWrite).toBe(4)
      yield* eventually(
        check(() => {
          const result = registry.get(total)
          expect(AsyncResult.isSuccess(result)).toBe(true)
          if (AsyncResult.isSuccess(result)) expect(result.value).toBe(2)
        }),
      )
      const firstEntries = yield* counters.journalFor(aliceKey).entries
      expect(firstEntries).toHaveLength(1)

      // The same canonical graph writes through the same runtime.
      const incrementAgain = alice.mutation(Increment)
      registry.set(incrementAgain, 3)
      const secondWrite = yield* AtomRegistry.getResult(
        registry,
        incrementAgain,
        settled,
      )
      expect(secondWrite).toBe(6)
      yield* eventually(
        check(() => {
          const result = registry.get(total)
          expect(AsyncResult.isSuccess(result)).toBe(true)
          if (AsyncResult.isSuccess(result)) expect(result.value).toBe(5)
        }),
      )
      const secondEntries = yield* counters.journalFor(aliceKey).entries
      expect(secondEntries).toHaveLength(2)
      expect(counters.activations.opened).toBe(1)

      // A different canonical key gets its own runtime, journal, and total.
      const bobKey = { accountId: "bob", resource: "counter" }
      const bob = counters.registration.at(bobKey)
      const bobTotal = bob.query(ReadTotal)(undefined)
      registry.mount(bobTotal)
      const bobInitial = yield* waitSuccess(registry, bobTotal)
      expect(bobInitial).toBe(0)
      expect(counters.activations.opened).toBe(2)
      const bobEntries = yield* counters.journalFor(bobKey).entries
      expect(bobEntries).toHaveLength(0)

      registry.dispose()
      yield* eventually(
        check(() => expect(counters.activations.closed).toBe(2)),
      )
    }),
  )

  it.live("surfaces the layer's typed build failure on query and command", () =>
    Effect.gen(function* () {
      const counters = makeCounters<CannotOpen>({
        owner: () =>
          Layer.effect(BrowserReplica.Owner, Effect.fail(new CannotOpen())),
      })
      const bound = counters.registration.at({
        accountId: "alice",
        resource: "counter",
      })
      const registry = AtomRegistry.make()
      yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()))

      const total = bound.query(ReadTotal)(undefined)
      registry.mount(total)
      yield* eventually(
        check(() => {
          const result = registry.get(total)
          expect(AsyncResult.isFailure(result)).toBe(true)
          if (AsyncResult.isFailure(result))
            expect(Cause.squash(result.cause)).toBeInstanceOf(CannotOpen)
        }),
      )

      const increment = bound.mutation(Increment)
      registry.set(increment, 1)
      const error = yield* AtomRegistry.getResult(
        registry,
        increment,
        settled,
      ).pipe(Effect.flip)
      expect(error).toBeInstanceOf(CannotOpen)
    }),
  )
})
