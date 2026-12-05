import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as TestClock from "effect/testing/TestClock"
import * as Preferences from "../src/preferences/Preferences.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Replica from "../src/replication/Replica.ts"
import {
  replicaAddressForDatabase,
  type ReplicaLease,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"
import * as PreferencesReplica from "../src/sync/PreferencesReplica.ts"
import { check, eventually } from "./harness.ts"
import { testReplicaLease } from "./replicaLease.ts"

const makePlatform = Effect.sync(() => {
  const journals = new Map<string, EventJournal.EventJournal["Service"]>()
  const identityLocks = new Map<string, Semaphore.Semaphore>()
  const storage = new Map<string, string>()
  let activeJournals = 0
  let remoteStarts = 0
  let remoteStops = 0
  const registrations: Array<{ userId: string; publicKey: string }> = []
  let registrationFailures = 0
  const keyValueStore = KeyValueStore.makeStringOnly({
    get: (key) => Effect.succeed(storage.get(key)),
    set: (key, value) => Effect.sync(() => void storage.set(key, value)),
    remove: (key) => Effect.sync(() => void storage.delete(key)),
    clear: Effect.sync(() => storage.clear()),
    size: Effect.sync(() => storage.size),
    keys: Effect.sync(() => [...storage.keys()]),
  })
  const platform = {
    resolveAddress: replicaAddressForDatabase,
    acquireReplicaLease: (database: string) =>
      Effect.succeed(testReplicaLease(database)),
    journal: (lease: ReplicaLease) =>
      Layer.effect(
        EventJournal.EventJournal,
        Effect.acquireRelease(
          Effect.gen(function* () {
            let journal = journals.get(lease.database)
            if (journal === undefined) {
              journal = yield* EventJournal.makeMemory
              journals.set(lease.database, journal)
            }
            activeJournals++
            return journal
          }),
          () => Effect.sync(() => activeJournals--),
        ),
      ),
    withIdentityLock: <A, E>(account: string, effect: Effect.Effect<A, E>) => {
      let lock = identityLocks.get(account)
      if (lock === undefined) {
        lock = Semaphore.makeUnsafe(1)
        identityLocks.set(account, lock)
      }
      return lock.withPermit(effect)
    },
    remote: () =>
      Layer.effect(
        EventLogRemote.EventLogRemote,
        Effect.acquireRelease(
          Effect.sync(() => {
            remoteStarts++
          }),
          () => Effect.sync(() => remoteStops++),
        ).pipe(Effect.andThen(Effect.never)),
      ),
    registerIdentity: (
      userId: string,
      identity: EventLog.Identity["Service"],
    ) =>
      Effect.suspend(() => {
        registrations.push({ userId, publicKey: identity.publicKey })
        if (registrationFailures > 0) {
          registrationFailures--
          return Effect.fail("registration failed")
        }
        return Effect.void
      }),
    persistent: Layer.succeed(KeyValueStore.KeyValueStore, keyValueStore),
    session: Layer.succeed(KeyValueStore.KeyValueStore, keyValueStore),
    recoveryHints: Stream.empty,
  }
  return {
    platform,
    activeJournals: () => activeJournals,
    remoteStarts: () => remoteStarts,
    remoteStops: () => remoteStops,
    registrations,
    failRegistrations: (count: number) => {
      registrationFailures = count
    },
  }
})

const withScope = <A, E, R>(effect: Effect.Effect<A, E, R | Scope.Scope>) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const value = yield* effect.pipe(Scope.provide(scope))
    return { value, close: Scope.close(scope, Exit.void) }
  })

const openPreferences = (userId: string, platform: ReplicaPlatform) =>
  Effect.gen(function* () {
    const context = yield* Layer.build(
      PreferencesReplica.layer(
        Layer.succeed(BrowserReplica.Owner, { userId, platform }),
      ),
    )
    return yield* Context.get(context, BrowserReplica.Service).space(
      Preferences.preferenceStoreIdFor(userId),
    )
  })

describe("replica remote lifecycle", () => {
  it("controls per-replica remote lifecycle and releases it with the scope", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const fixture = yield* makePlatform
        const { platform } = fixture
        const opened = yield* withScope(
          Layer.build(
            CharacterReplica.layer(
              CharacterReplica.owner(
                Layer.succeed(BrowserReplica.Owner, {
                  userId: "alice",
                  platform,
                }),
                "fox",
              ),
              "fox",
            ),
          ).pipe(
            Effect.map((context) =>
              Context.get(context, BrowserReplica.Controls),
            ),
          ),
        )
        yield* eventually(check(() => expect(fixture.remoteStarts()).toBe(1)))
        const firstStarts = fixture.remoteStarts()
        yield* opened.value.disconnect
        const stoppedByDisconnect = fixture.remoteStops()
        yield* opened.value.setAccessAllowed(false)
        const startsWhileDenied = fixture.remoteStarts()
        yield* opened.value.connect
        const startsWhileOfflineDenied = fixture.remoteStarts()
        yield* opened.value.setAccessAllowed(true)
        yield* eventually(check(() => expect(fixture.remoteStarts()).toBe(2)))
        const startsWhileOffline = fixture.remoteStarts()
        yield* opened.value.connect
        const startsAfterConnect = fixture.remoteStarts()
        yield* opened.close
        const stopsAfterClose = fixture.remoteStops()
        return {
          firstStarts,
          stoppedByDisconnect,
          startsWhileDenied,
          startsWhileOfflineDenied,
          startsWhileOffline,
          startsAfterConnect,
          stopsAfterClose,
          registrations: fixture.registrations.length,
        }
      }),
    )
    expect(result.firstStarts).toBe(1)
    expect(result.stoppedByDisconnect).toBe(1)
    expect(result.startsWhileDenied).toBe(1)
    expect(result.startsWhileOfflineDenied).toBe(1)
    // connect clears the manual-offline preference even while access is denied;
    // restoring access therefore starts the remote fiber.
    expect(result.startsWhileOffline).toBe(2)
    expect(result.startsAfterConnect).toBe(2)
    expect(result.stopsAfterClose).toBe(2)
    expect(result.registrations).toBe(2)
  })
})

describe("PreferencesReplica", () => {
  it.effect(
    "retries failed identity registration and stops retrying after scope close",
    () =>
      Effect.gen(function* () {
        const fixture = yield* makePlatform
        fixture.failRegistrations(3)
        const opened = yield* withScope(
          openPreferences("retry-user", fixture.platform),
        )
        yield* TestClock.adjust("600 millis")
        expect(fixture.registrations).toHaveLength(2)
        yield* opened.close
        yield* TestClock.adjust("2 seconds")
        expect(fixture.registrations).toHaveLength(2)
      }),
  )

  it("coordinates account identities, isolates instances, closes scopes, and restores offline writes", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const { platform, activeJournals, registrations } = yield* makePlatform
        const failedLock = yield* Effect.result(
          platform.withIdentityLock("failed-account", Effect.fail("expected")),
        )
        const afterFailure = yield* platform.withIdentityLock(
          "failed-account",
          Effect.succeed("released"),
        )
        const entered = yield* Deferred.make<void>()
        const locked = yield* Effect.forkChild(
          platform.withIdentityLock(
            "cancelled-account",
            Effect.andThen(Deferred.succeed(entered, undefined), Effect.never),
          ),
        )
        yield* Deferred.await(entered)
        yield* Fiber.interrupt(locked)
        const afterInterrupt = yield* platform.withIdentityLock(
          "cancelled-account",
          Effect.succeed("released"),
        )
        const [first, second] = yield* Effect.all(
          [
            withScope(openPreferences("alice", platform)),
            withScope(openPreferences("alice", platform)),
          ],
          { concurrency: 2 },
        )
        const other = yield* withScope(openPreferences("bob", platform))
        const readIdentity = (userId: string) =>
          KeyValueStore.KeyValueStore.use((store) =>
            Replica.readExistingIdentity(
              store,
              `preferences-eventlog-identity:${userId}`,
            ),
          ).pipe(Effect.provide(platform.persistent))
        const aliceIdentity = yield* readIdentity("alice")
        const bobIdentity = yield* readIdentity("bob")
        expect(aliceIdentity?.publicKey).toBeDefined()
        expect(bobIdentity?.publicKey).toBeDefined()
        expect(aliceIdentity?.publicKey).not.toBe(bobIdentity?.publicKey)
        yield* eventually(
          check(() => {
            expect(
              registrations.filter(({ userId }) => userId === "alice"),
            ).toEqual([
              { userId: "alice", publicKey: aliceIdentity?.publicKey },
              { userId: "alice", publicKey: aliceIdentity?.publicKey },
            ])
          }),
        )
        const activeDuringOpen = activeJournals()

        yield* first.value.mutate(
          Preferences.WritePreference,
          Preferences.UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: true,
          }).payload,
        )
        const firstValue = yield* first.value.query(
          Preferences.ReadPreferences,
          undefined,
        )
        const otherValue = yield* other.value.query(
          Preferences.ReadPreferences,
          undefined,
        )
        yield* first.close
        yield* second.close
        yield* other.close
        const activeAfterClose = activeJournals()

        const reopened = yield* withScope(openPreferences("alice", platform))
        const restored = yield* reopened.value.query(
          Preferences.ReadPreferences,
          undefined,
        )
        expect((yield* readIdentity("alice"))?.publicKey).toBe(
          aliceIdentity?.publicKey,
        )
        yield* reopened.close
        const activeAfterReopenClose = activeJournals()

        return {
          firstValue,
          otherValue,
          restored,
          afterFailure,
          afterInterrupt,
          failedLock,
          activeDuringOpen,
          activeAfterClose,
          activeAfterReopenClose,
        }
      }),
    )
    expect(result.firstValue.showMatureContent).toBe(true)
    expect(result.otherValue.showMatureContent).toBe(false)
    expect(result.restored.showMatureContent).toBe(true)
    expect(result.afterFailure).toBe("released")
    expect(result.afterInterrupt).toBe("released")
    expect(result.failedLock._tag).toBe("Failure")
    expect(result.activeDuringOpen).toBe(3)
    expect(result.activeAfterClose).toBe(0)
    expect(result.activeAfterReopenClose).toBe(0)
    expect(Preferences.userPreferenceDefaults.showMatureContent).toBe(false)
  })
})
