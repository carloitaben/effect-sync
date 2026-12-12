import { expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import {
  EventJournal,
  EventLog,
  EventLogEncryption,
  EventLogRemote,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { TestClock } from "effect/testing"
import { labelOf } from "../src/editor/SyncPanel.tsx"
import { replicaAddressForDatabase } from "../src/replication/ReplicaPlatform.ts"
import type { ReplicaPlatform } from "../src/replication/ReplicaPlatform.ts"
import type { Diagnostics } from "../src/replication/SyncStatus.ts"
import * as SyncStatus from "../src/replication/SyncStatus.ts"

const write = (journal: EventJournal.EventJournal["Service"]) =>
  journal.write({
    event: "Row.v1",
    primaryKey: "peer",
    payload: Uint8Array.of(1),
    effect: (entry) => Effect.succeed(entry),
  })

it.effect("starts a fresh stall baseline for each observed peer backlog", () =>
  Effect.gen(function* () {
    const journal = yield* EventJournal.makeMemory
    const remoteId = EventJournal.makeRemoteIdUnsafe()
    const address = replicaAddressForDatabase("sync-status-peer-pending")
    const storageContext = yield* Layer.build(KeyValueStore.layerMemory)
    const persistent = Context.get(storageContext, KeyValueStore.KeyValueStore)
    const sessionContext = yield* Layer.build(KeyValueStore.layerMemory)
    const session = Context.get(sessionContext, KeyValueStore.KeyValueStore)
    yield* persistent.set(address.remoteIdKey, Base64.encode(remoteId))

    const platform: ReplicaPlatform = {
      resolveAddress: replicaAddressForDatabase,
      journal: () => Layer.succeed(EventJournal.EventJournal, journal),
      persistent: Layer.succeed(KeyValueStore.KeyValueStore, persistent),
      session: Layer.succeed(KeyValueStore.KeyValueStore, session),
      recoveryHints: Stream.empty,
      withIdentityLock: (_account, effect) => effect,
      registerIdentity: () => Effect.void,
      remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    }
    const identity = yield* EventLog.makeIdentity.pipe(
      Effect.provide(EventLogEncryption.layerSubtle),
    )
    const registryContext = yield* Layer.build(EventLog.layerRegistry)
    const registry = Context.get(registryContext, EventLog.Registry)
    const diagnostics = yield* SubscriptionRef.make<Diagnostics>({
      identityPublicKey: identity.publicKey,
      remoteId: undefined,
      journalEntries: 0,
      recentEvents: [],
      logs: [],
    })
    const status = yield* SyncStatus.make({
      platform,
      userId: "alice",
      identity,
      registry,
      journal,
      address,
      database: address.database,
      diagnostics,
    })

    const poll = Effect.gen(function* () {
      yield* TestClock.adjust("1 second")
      yield* Effect.yieldNow
    })
    yield* poll
    let current = yield* SubscriptionRef.get(status.sync)
    expect(current.pending).toBe(0)

    // This write represents another tab: it deliberately bypasses local invalidation.
    yield* write(journal)
    yield* poll
    current = yield* SubscriptionRef.get(status.sync)
    const firstBaseline = current.lastProgressAt
    expect(firstBaseline).toBeDefined()
    expect(
      labelOf({ ...current, connection: "connected" }, firstBaseline! + 10_001),
    ).toBe("stuck: uploads not draining")

    const stablePositive = current
    yield* poll
    current = yield* SubscriptionRef.get(status.sync)
    expect(current.lastProgressAt).toBe(stablePositive.lastProgressAt)
    const drained = yield* journal.withRemoteUncommited(remoteId, (entries) =>
      Effect.succeed(entries.length),
    )
    expect(drained._tag).toBe("Some")
    yield* poll
    current = yield* SubscriptionRef.get(status.sync)
    expect(current.pending).toBe(0)
    const drainedBaseline = current.lastProgressAt

    yield* poll
    current = yield* SubscriptionRef.get(status.sync)
    expect(current.lastProgressAt).toBe(drainedBaseline)
    yield* write(journal)
    yield* poll
    current = yield* SubscriptionRef.get(status.sync)
    const secondBaseline = current.lastProgressAt
    expect(secondBaseline).toBeGreaterThan(drainedBaseline!)
    expect(
      labelOf(
        { ...current, connection: "connected" },
        secondBaseline! + 10_001,
      ),
    ).toBe("stuck: uploads not draining")
  }).pipe(Effect.scoped),
)
