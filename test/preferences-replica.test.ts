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
import { describe, expect, it } from "vitest"
import * as Preferences from "../src/preferences/Preferences.ts"
import * as Replica from "../src/replication/Replica.ts"
import { replicaAddressForDatabase } from "../src/replication/ReplicaPlatform.ts"
import * as PreferencesReplica from "../src/sync/PreferencesReplica.ts"

const makePlatform = Effect.sync(() => {
  const journals = new Map<string, EventJournal.EventJournal["Service"]>()
  const identityLocks = new Map<string, Semaphore.Semaphore>()
  const storage = new Map<string, string>()
  let activeJournals = 0
  let remoteStarts = 0
  let remoteStops = 0
  let registrations = 0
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
    journal: (database: string) =>
      Layer.effect(
        EventJournal.EventJournal,
        Effect.acquireRelease(
          Effect.gen(function* () {
            let journal = journals.get(database)
            if (journal === undefined) {
              journal = yield* EventJournal.makeMemory
              journals.set(database, journal)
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
            return {} as EventLogRemote.EventLogRemote["Service"]
          }),
          () => Effect.sync(() => remoteStops++),
        ).pipe(Effect.andThen(Effect.never)),
      ),
    registerIdentity: (
      _userId: string,
      _identity: EventLog.Identity["Service"],
    ) =>
      Effect.suspend(() => {
        registrations++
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
    registrations: () => registrations,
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

describe("PreferencesReplica through Replica.open", () => {
  it("controls per-replica remote lifecycle and releases it with the scope", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const fixture = yield* makePlatform
        const { platform } = fixture
        const definition = {
          ...PreferencesReplica.definition,
          syncPolicy: {
            _tag: "Controlled" as const,
            policy: () => ({
              _tag: "Controlled" as const,
              offlineKey: "test-offline:alice",
            }),
          },
        }
        const opened = yield* withScope(
          Replica.open(definition, "alice", platform),
        )
        yield* Effect.sleep("10 millis")
        const firstStarts = fixture.remoteStarts()
        yield* opened.value.disconnect
        const stoppedByDisconnect = fixture.remoteStops()
        yield* opened.value.setAccessAllowed(false)
        const startsWhileDenied = fixture.remoteStarts()
        yield* opened.value.connect
        const startsWhileOfflineDenied = fixture.remoteStarts()
        yield* opened.value.setAccessAllowed(true)
        yield* Effect.sleep("10 millis")
        const startsWhileOffline = fixture.remoteStarts()
        yield* opened.value.connect
        yield* Effect.sleep("10 millis")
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
          registrations: fixture.registrations(),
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

  it("retries failed identity registration and stops retrying after scope close", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const fixture = yield* makePlatform
        fixture.failRegistrations(1)
        const opened = yield* withScope(
          Replica.open(
            PreferencesReplica.definition,
            "retry-user",
            fixture.platform,
          ),
        )
        yield* Effect.sleep("650 millis")
        const attempts = fixture.registrations()
        yield* opened.close
        yield* Effect.sleep("20 millis")
        return { attempts, afterClose: fixture.registrations() }
      }),
    )
    expect(result.attempts).toBeGreaterThanOrEqual(2)
    expect(result.afterClose).toBe(result.attempts)
  })

  it("coordinates account identities, isolates instances, closes scopes, and restores offline writes", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const { platform, activeJournals } = yield* makePlatform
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
            withScope(
              Replica.open(PreferencesReplica.definition, "alice", platform),
            ),
            withScope(
              Replica.open(PreferencesReplica.definition, "alice", platform),
            ),
          ],
          { concurrency: 2 },
        )
        const other = yield* withScope(
          Replica.open(PreferencesReplica.definition, "bob", platform),
        )
        const sameAccountIdentity =
          first.value.identity.publicKey === second.value.identity.publicKey
        const distinctAccountIdentity =
          first.value.identity.publicKey !== other.value.identity.publicKey
        const activeDuringOpen = activeJournals()

        const firstPreferences = Context.get(
          first.value.context,
          PreferencesReplica.PreferencesProjection,
        )
        const otherPreferences = Context.get(
          other.value.context,
          PreferencesReplica.PreferencesProjection,
        )
        yield* firstPreferences.set("showMatureContent", true)
        const firstValue = yield* firstPreferences.get("showMatureContent")
        const otherValue = yield* otherPreferences.get("showMatureContent")
        yield* first.close
        yield* second.close
        yield* other.close
        const activeAfterClose = activeJournals()

        const reopened = yield* withScope(
          Replica.open(PreferencesReplica.definition, "alice", platform),
        )
        const reopenedPreferences = Context.get(
          reopened.value.context,
          PreferencesReplica.PreferencesProjection,
        )
        const restored = yield* reopenedPreferences.get("showMatureContent")
        yield* reopened.close
        const activeAfterReopenClose = activeJournals()

        return {
          firstValue,
          otherValue,
          restored,
          afterFailure,
          afterInterrupt,
          failedLock,
          sameAccountIdentity,
          distinctAccountIdentity,
          activeDuringOpen,
          activeAfterClose,
          activeAfterReopenClose,
        }
      }),
    )
    expect(result.firstValue).toBe(true)
    expect(result.otherValue).toBe(false)
    expect(result.restored).toBe(true)
    expect(result.afterFailure).toBe("released")
    expect(result.afterInterrupt).toBe("released")
    expect(result.failedLock._tag).toBe("Failure")
    expect(result.sameAccountIdentity).toBe(true)
    expect(result.distinctAccountIdentity).toBe(true)
    expect(result.activeDuringOpen).toBe(3)
    expect(result.activeAfterClose).toBe(0)
    expect(result.activeAfterReopenClose).toBe(0)
    expect(Preferences.userPreferenceDefaults.showMatureContent).toBe(false)
  })
})
