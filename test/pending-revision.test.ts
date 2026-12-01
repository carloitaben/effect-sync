import { expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import { EventJournal, EventLogRemote } from "effect/eventlog"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { TestClock } from "effect/testing"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"

it.effect("discards a pending count read before a local edit", () =>
  Effect.gen(function* () {
    const journalContext = yield* Layer.build(EventJournal.layerMemory)
    const native = Context.get(journalContext, EventJournal.EventJournal)
    const storageContext = yield* Layer.build(KeyValueStore.layerMemory)
    const persistent = Context.get(storageContext, KeyValueStore.KeyValueStore)
    const config = { userId: "alice", characterId: "fox" }
    yield* persistent.set(
      CharacterReplica.remoteIdKey(CharacterReplica.journalDatabase(config)),
      Base64.encode(new Uint8Array(16)),
    )
    const staleStarted = yield* Deferred.make<void>()
    const releaseStale = yield* Deferred.make<void>()
    const freshStarted = yield* Deferred.make<void>()
    const nextPollStarted = yield* Deferred.make<void>()
    const releaseFresh = yield* Deferred.make<void>()
    let armed = false
    let freshReads = 0
    const journal: EventJournal.EventJournal["Service"] = {
      ...native,
      withRemoteUncommited: (id, f) =>
        native.withRemoteUncommited(id, f).pipe(
          // An empty native journal succeeds without invoking the callback.
          // No uploader runs on this local-only platform.
          Effect.tap((result) =>
            Effect.gen(function* () {
              if (!armed || Option.isSome(result)) return
              armed = false
              yield* Deferred.succeed(staleStarted, undefined)
              yield* Deferred.await(releaseStale)
            }),
          ),
          Effect.tapError((error) =>
            Effect.gen(function* () {
              if (
                typeof error !== "object" ||
                error === null ||
                !("_tag" in error) ||
                error._tag !== "PendingCount"
              )
                return
              expect("count" in error && error.count).toBe(1)
              // Gate after native failure/finalization, preserving its checkpoint.
              freshReads++
              yield* Deferred.succeed(
                freshReads === 1 ? freshStarted : nextPollStarted,
                undefined,
              )
              yield* Deferred.await(releaseFresh)
            }),
          ),
        ),
    }
    const transport =
      yield* SubscriptionRef.make<CharacterReplica.TransportState>("connected")
    const replica = yield* CharacterReplica.make(
      config,
      {
        journal: () => Layer.succeed(EventJournal.EventJournal, journal),
        persistent: Layer.succeed(KeyValueStore.KeyValueStore, persistent),
        session: KeyValueStore.layerMemory,
        registerIdentity: () => Effect.void,
        remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
      },
      transport,
    )
    yield* SubscriptionRef.changes(replica.sync).pipe(
      Stream.filter((sync) => sync.pending === 0),
      Stream.runHead,
    )

    armed = true
    yield* TestClock.adjust("1 second")
    yield* Deferred.await(staleStarted)
    yield* replica.disconnect
    const patch = yield* replica
      .patch({ name: "Offline edit" })
      .pipe(Effect.forkScoped)
    yield* Deferred.await(freshStarted)
    expect((yield* SubscriptionRef.get(replica.sync)).pending).toBeUndefined()
    yield* Deferred.succeed(releaseStale, undefined)
    yield* TestClock.adjust("1 second")
    // The following poll proves the old refresh finished, without letting a
    // fresh count overwrite an incorrectly published stale zero.
    yield* Deferred.await(nextPollStarted)
    expect((yield* SubscriptionRef.get(replica.sync)).pending).toBeUndefined()
    yield* Deferred.succeed(releaseFresh, undefined)
    yield* Fiber.join(patch)
    expect((yield* SubscriptionRef.get(replica.sync)).pending).toBe(1)
    const pending = yield* replica.countPending
    expect(pending).toBe(1)
  }).pipe(Effect.scoped),
)
