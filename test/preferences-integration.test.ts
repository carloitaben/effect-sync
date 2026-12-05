import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import { AtomRegistry } from "effect/reactivity"
import {
  preferenceStoreIdFor,
  preferencesJournalDatabaseFor,
  ReadPreferences,
  UserPreferenceAssignment,
  userPreferenceDefaults,
  WritePreference,
} from "../src/preferences/Preferences.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import type { ReplicaPlatform } from "../src/replication/ReplicaPlatform.ts"
import * as PreferencesReplica from "../src/sync/PreferencesReplica.ts"
import {
  check,
  eventually,
  makeDevice,
  prepareDatabase,
  startServer,
  tempDbFile,
} from "./harness.ts"
import { testReplicaLease } from "./replicaLease.ts"

const openPreferences = (userId: string, platform: ReplicaPlatform) =>
  Effect.gen(function* () {
    const graph = ReplicaAtom.make(
      PreferencesReplica.layer(
        Layer.succeed(BrowserReplica.Owner, { userId, platform }),
      ),
    )
    const space = preferenceStoreIdFor(userId)
    const values = graph.query(space, ReadPreferences)(undefined)
    const set = graph.mutation(space, WritePreference)
    const registry = AtomRegistry.make()
    const close = Effect.sync(() => registry.dispose())
    yield* Effect.addFinalizer(() => close)
    registry.mount(values)
    return {
      expectValues: (expected: typeof userPreferenceDefaults) =>
        eventually(
          check(() =>
            expect(registry.get(values)).toMatchObject({
              _tag: "Success",
              value: expected,
            }),
          ),
        ),
      write: (row: typeof UserPreferenceAssignment.schema.Type) =>
        Effect.sync(() =>
          registry.set(set, UserPreferenceAssignment.set(row).payload),
        ),
      close,
    }
  })

describe("Preferences EventLog integration", () => {
  it.live(
    "publishes local and remote assignments, keeps native history across reopen, and isolates accounts",
    () =>
      Effect.gen(function* () {
        const filename = tempDbFile()
        yield* prepareDatabase(filename)
        const server = {
          current: yield* Effect.acquireRelease(
            startServer(filename),
            (server) => server.close,
          ),
        }
        const ownerDevice = yield* makeDevice(server)
        const peerDevice = yield* makeDevice(server)
        const otherDevice = yield* makeDevice(server)
        const owner = yield* openPreferences("alice", ownerDevice.platform)
        const peer = yield* openPreferences("alice", peerDevice.platform)
        const other = yield* openPreferences("bob", otherDevice.platform)

        yield* owner.expectValues(userPreferenceDefaults)
        yield* peer.expectValues(userPreferenceDefaults)
        yield* other.expectValues(userPreferenceDefaults)
        const mature = { ...userPreferenceDefaults, showMatureContent: true }
        yield* owner.write({ setting: "showMatureContent", value: true })
        yield* owner.expectValues(mature)
        yield* peer.expectValues(mature)
        yield* owner.write({ setting: "showMatureContent", value: false })
        yield* owner.expectValues(userPreferenceDefaults)
        yield* peer.expectValues(userPreferenceDefaults)
        yield* owner.write({ setting: "showMatureContent", value: true })
        yield* peer.expectValues(mature)
        yield* other.expectValues(userPreferenceDefaults)

        const database = preferencesJournalDatabaseFor("alice")
        const readEntries = (platform: ReplicaPlatform) =>
          EventJournal.EventJournal.use((journal) => journal.entries).pipe(
            // The test platform widens journal acquisition failure to unknown.
            Effect.provide(
              // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- test platform widens the journal error to unknown
              platform.journal(testReplicaLease(database)),
            ),
            Effect.orDie,
          )
        const original = yield* readEntries(ownerDevice.platform)
        expect(original).toHaveLength(3)
        for (const entry of original) {
          expect(entry).toMatchObject({
            event: "UserPreferenceAssignment.v1",
            primaryKey: "showMatureContent",
          })
        }

        const freshDevice = yield* makeDevice(server)
        const fresh = yield* openPreferences("alice", freshDevice.platform)
        yield* fresh.expectValues(mature)
        const compacted = yield* readEntries(freshDevice.platform)
        expect(compacted.map((entry) => entry.idString)).toEqual([
          original.at(-1)?.idString,
        ])

        yield* owner.close
        const reopened = yield* openPreferences("alice", ownerDevice.platform)
        yield* reopened.expectValues(mature)
        const restored = yield* readEntries(ownerDevice.platform)
        expect(restored).toEqual(original)
        yield* reopened.write({ setting: "blurSensitiveImages", value: false })
        const updated = { ...mature, blurSensitiveImages: false }
        yield* reopened.expectValues(updated)
        yield* peer.expectValues(updated)
        yield* fresh.expectValues(updated)
        yield* other.expectValues(userPreferenceDefaults)
      }),
  )
})
