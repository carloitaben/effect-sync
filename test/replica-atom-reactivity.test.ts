import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal, EventLogRemote } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Queue from "effect/Queue"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import { expectTypeOf } from "vitest"
import { BookmarkCompaction } from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Definition from "../src/replication/Definition.ts"
import * as Query from "../src/replication/Query.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"

class SnapshotFailed extends Schema.TaggedError<
  SnapshotFailed,
  { readonly brand: unique symbol }
>()("SnapshotFailed", {}) {}

type Snapshot = ReadonlyMap<
  string,
  { readonly score: number; readonly at: Date }
>

const ReadSnapshot = Query.make("ReadSnapshot", {
  success: Schema.ReadonlyMap(
    Schema.String,
    Schema.Struct({ score: Schema.Finite, at: Schema.Date }),
  ),
  error: SnapshotFailed,
})

const DefinitionSource = Definition.make({
  version: 1,
  models: [],
  mutations: [],
  queries: [ReadSnapshot],
})

const eventually = <A, E, R>(effect: Effect.Effect<A, E, R>, timeout = 4_000) =>
  Effect.retry(effect, {
    schedule: Schedule.spaced("10 millis"),
    times: Math.ceil(timeout / 10),
  })

const waitUntil = (predicate: () => boolean) =>
  eventually(
    Effect.suspend(() =>
      predicate() ? Effect.void : Effect.fail("not yet"),
    ).pipe(Effect.mapError(() => new Error("condition not met"))),
  )

const memoryOwner = Effect.map(EventJournal.makeMemory, (journal) => {
  const platform: ReplicaPlatform = {
    resolveAddress: replicaAddressForDatabase,
    journal: () => Layer.succeed(EventJournal.EventJournal, journal),
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    registerIdentity: () => Effect.void,
    withIdentityLock: (_id, effect) => effect,
    persistent: KeyValueStore.layerMemory,
    session: KeyValueStore.layerMemory,
    recoveryHints: Stream.empty,
  }
  return BrowserReplica.Owner.of({ userId: "alice", platform })
})

const makeRegistry = Effect.acquireRelease(
  Effect.sync(() => AtomRegistry.make()),
  (registry) => Effect.sync(() => registry.dispose()),
)

const snapshot = (score: number, at: number): Snapshot =>
  new Map([["fox", { score, at: new Date(at) }]])

interface State {
  value: Snapshot
  fail: boolean
}

const build = (
  state: State,
  changes: Queue.Queue<void>,
  observed?: Queue.Queue<void>,
) =>
  Effect.gen(function* () {
    const owner = yield* memoryOwner
    const locals =
      observed === undefined
        ? Layer.empty
        : Layer.succeed(BrowserReplica.QueryObserver, {
            observe: (_operation, _payload, effect) =>
              Stream.fromQueue(observed).pipe(Stream.mapEffect(() => effect)),
          })
    return BrowserReplica.layer(
      BrowserReplica.accountResource(
        Layer.succeed(BrowserReplica.Owner, owner),
        {
          name: "snapshot",
          resource: BookmarksDescriptor.resource,
          compaction: BookmarkCompaction,
        },
      ),
      {
        name: "snapshot",
        definition: DefinitionSource,
        handlers: ReadSnapshot.toLayer(() =>
          Effect.suspend(() =>
            state.fail
              ? Effect.fail(new SnapshotFailed())
              : Effect.succeed(state.value),
          ),
        ),
        locals,
        changes: Effect.succeed(Stream.fromQueue(changes)),
      },
    )
  })

describe("replica atom reactivity", () => {
  it.live("suppresses only equivalent successes in the coarse fallback", () =>
    Effect.gen(function* () {
      const changes = yield* Queue.unbounded<void>()
      const state: State = { value: snapshot(1, 1_000), fail: false }
      const graph = ReplicaAtom.make(yield* build(state, changes))
      const registry = yield* makeRegistry
      const atom = graph.query(
        BookmarksDescriptor.resource.make("alice"),
        ReadSnapshot,
      )(undefined)
      let notifications = 0
      const seen: Array<AsyncResult.AsyncResult<Snapshot, unknown>> = []
      yield* Effect.sync(() => {
        registry.subscribe(atom, (value) => {
          notifications += 1
          seen.push(value as AsyncResult.AsyncResult<Snapshot, unknown>)
        })
        registry.mount(atom)
      })
      yield* Queue.offer(changes, undefined)
      yield* waitUntil(() => registry.get(atom)._tag === "Success")
      const settledNotifications = notifications

      // A structurally equal Map (new instances, equal Date time) must not
      // notify. The query still reran because the coarse stream emitted.
      state.value = snapshot(1, 1_000)
      yield* Queue.offer(changes, undefined)
      yield* Effect.sleep("40 millis")
      expect(notifications).toBe(settledNotifications)

      // A different Date value does notify.
      state.value = snapshot(1, 2_000)
      yield* Queue.offer(changes, undefined)
      yield* waitUntil(() => notifications > settledNotifications)
      expect(seen.at(-1)).toMatchObject({ _tag: "Success" })

      // A failure is never suppressed by the previous success.
      const beforeFailure = notifications
      state.fail = true
      yield* Queue.offer(changes, undefined)
      yield* waitUntil(() => notifications > beforeFailure)
      expect(registry.get(atom)._tag).toBe("Failure")

      // Failure -> equal success is a tag transition and must notify.
      const beforeRecovery = notifications
      state.fail = false
      yield* Queue.offer(changes, undefined)
      yield* waitUntil(() => notifications > beforeRecovery)
      expect(registry.get(atom)._tag).toBe("Success")
    }),
  )

  it.live("a registered observer bypasses the coarse changes stream", () =>
    Effect.gen(function* () {
      const changes = yield* Queue.unbounded<void>()
      const observed = yield* Queue.unbounded<void>()
      const state: State = { value: snapshot(1, 1_000), fail: false }
      const graph = ReplicaAtom.make(yield* build(state, changes, observed))
      const registry = yield* makeRegistry
      const atom = graph.query(
        BookmarksDescriptor.resource.make("alice"),
        ReadSnapshot,
      )(undefined)
      let notifications = 0
      yield* Effect.sync(() => {
        registry.subscribe(atom, () => {
          notifications += 1
        })
        registry.mount(atom)
      })
      yield* Queue.offer(observed, undefined)
      yield* waitUntil(() => registry.get(atom)._tag === "Success")
      const settled = notifications

      // Coarse change is never merged into a registered observation.
      state.value = snapshot(2, 2_000)
      yield* Queue.offer(changes, undefined)
      yield* Effect.sleep("40 millis")
      expect(registry.get(atom)).toMatchObject({
        _tag: "Success",
        value: snapshot(1, 1_000),
      })

      // The observer-driven emission reruns the actual query effect.
      yield* Queue.offer(observed, undefined)
      yield* waitUntil(() => notifications > settled)
      expect(registry.get(atom)).toMatchObject({
        _tag: "Success",
        value: snapshot(2, 2_000),
      })
    }),
  )

  it("keeps query handler and atom inference unchanged", () => {
    const state: State = { value: snapshot(1, 1_000), fail: false }
    const changes = Effect.runSync(Queue.unbounded<void>())
    const layer = Effect.runSync(build(state, changes))
    const graph = ReplicaAtom.make(layer)
    const atom = graph.query(
      BookmarksDescriptor.resource.make("alice"),
      ReadSnapshot,
    )(undefined)
    type AtomValue<A> = A extends Atom.Atom<infer V> ? V : never
    type Succeeded<V> = V extends {
      readonly _tag: "Success"
      readonly value: infer A
    }
      ? A
      : never
    expectTypeOf<Succeeded<AtomValue<typeof atom>>>().toEqualTypeOf<Snapshot>()
    // Stable family identity: the same space/definition/payload yields the
    // same atom, so a rerun cannot remount the component or reset selection.
    expect(
      graph.query(
        BookmarksDescriptor.resource.make("alice"),
        ReadSnapshot,
      )(undefined),
    ).toBe(atom)
  })
})
