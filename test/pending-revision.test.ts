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
import { TestClock } from "effect/testing"
import * as CharacterReplica from "../src/character/CharacterReplica.ts"
import { replicaAddressForDatabase } from "../src/replication/ReplicaPlatform.ts"
import { openReplica } from "./harness.ts"

it.effect("discards a pending count read before a local edit", () =>
  Effect.gen(function* () {
    const native = yield* EventJournal.makeMemory
    const storageContext = yield* Layer.build(KeyValueStore.layerMemory)
    const persistent = Context.get(storageContext, KeyValueStore.KeyValueStore)
    const sessionContext = yield* Layer.build(KeyValueStore.layerMemory)
    const session = Context.get(sessionContext, KeyValueStore.KeyValueStore)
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
                error._tag !== "PendingInspection"
              )
                return
              expect("entries" in error && error.entries).toHaveLength(1)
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
    const platform: CharacterReplica.ReplicaPlatform = {
      resolveAddress: replicaAddressForDatabase,
      journal: () => Layer.succeed(EventJournal.EventJournal, journal),
      persistent: Layer.succeed(KeyValueStore.KeyValueStore, persistent),
      session: Layer.succeed(KeyValueStore.KeyValueStore, session),
      recoveryHints: Stream.empty,
      withIdentityLock: (_account, effect) => effect,
      registerIdentity: () => Effect.void,
      remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    }
    const replica = yield* openReplica(config, platform)
    yield* Effect.yieldNow
    yield* TestClock.adjust("1 second")
    const initialStatus = yield* replica.sync
    expect(initialStatus.pending).toBe(0)
    expect(Object.hasOwn(initialStatus, "lastSyncAt")).toBe(false)
    const initialProgressAt = initialStatus.lastProgressAt
    expect(initialProgressAt).toBeUndefined()
    yield* TestClock.adjust("1 second")
    const unchangedStatus = yield* replica.sync
    expect(unchangedStatus.pending).toBe(0)
    expect(unchangedStatus.lastProgressAt).toBe(initialProgressAt)

    armed = true
    yield* TestClock.adjust("1 second")
    yield* Deferred.await(staleStarted)
    const patch = yield* replica
      .patch({ name: "Offline edit" })
      .pipe(Effect.forkScoped)
    yield* Deferred.await(freshStarted)
    expect((yield* replica.sync).pending).toBeUndefined()
    yield* Deferred.succeed(releaseStale, undefined)
    yield* TestClock.adjust("1 second")
    // The following poll proves the old refresh finished, without letting a
    // fresh count overwrite an incorrectly published stale zero.
    yield* Deferred.await(nextPollStarted)
    expect((yield* replica.sync).pending).toBeUndefined()
    yield* Deferred.succeed(releaseFresh, undefined)
    yield* Fiber.join(patch)
    expect((yield* replica.sync).pending).toBe(1)
    const pending = yield* replica.countPending
    expect(pending).toBe(1)
    yield* replica.close
  }).pipe(Effect.scoped),
)
