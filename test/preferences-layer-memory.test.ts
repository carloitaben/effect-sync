import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import {
  preferenceStoreIdFor,
  ReadPreferences,
  UserPreferenceAssignment,
  userPreferenceDefaults,
  WritePreference,
} from "../src/preferences/Preferences.ts"
import * as PreferencesReplica from "../src/preferences/PreferencesReplica.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import type { ReplicaPlatform } from "../src/replication/ReplicaPlatform.ts"
import {
  makeDevice,
  prepareDatabase,
  startServer,
  tempDbFile,
} from "./harness.ts"

const openPreferences = (userId: string, platform: ReplicaPlatform) =>
  Effect.scoped(
    Effect.gen(function* () {
      const context = yield* Layer.build(
        PreferencesReplica.layerMemory(
          Layer.succeed(BrowserReplica.Owner, { userId, platform }),
        ),
      )
      return yield* Context.get(context, BrowserReplica.Service).space(
        preferenceStoreIdFor(userId),
      )
    }),
  )

describe("preferences explicit in-memory adapter", () => {
  it.live(
    "uses native row semantics: remove is final for a later patch and patches never create rows",
    () =>
      Effect.gen(function* () {
        const filename = tempDbFile()
        yield* prepareDatabase(filename)
        const server = { current: yield* startServer(filename) }
        const device = yield* makeDevice(server)
        const space = yield* openPreferences("alice", device.platform)

        expect(yield* space.query(ReadPreferences, undefined)).toEqual(
          userPreferenceDefaults,
        )
        yield* space.mutate(
          WritePreference,
          UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: true,
          }).payload,
        )
        expect(yield* space.query(ReadPreferences, undefined)).toEqual({
          ...userPreferenceDefaults,
          showMatureContent: true,
        })

        // A removed row is gone; a later patch must not resurrect it.
        yield* space.mutate(
          WritePreference,
          UserPreferenceAssignment.remove("showMatureContent").payload,
        )
        expect(yield* space.query(ReadPreferences, undefined)).toEqual(
          userPreferenceDefaults,
        )
        yield* space.mutate(
          WritePreference,
          UserPreferenceAssignment.patch("showMatureContent", {
            value: true,
          }).payload,
        )
        expect(yield* space.query(ReadPreferences, undefined)).toEqual(
          userPreferenceDefaults,
        )

        // Patching an existing row still updates it.
        yield* space.mutate(
          WritePreference,
          UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: true,
          }).payload,
        )
        yield* space.mutate(
          WritePreference,
          UserPreferenceAssignment.patch("showMatureContent", {
            value: false,
          }).payload,
        )
        expect(yield* space.query(ReadPreferences, undefined)).toEqual(
          userPreferenceDefaults,
        )

        const reopened = yield* openPreferences("alice", device.platform)
        expect(yield* reopened.query(ReadPreferences, undefined)).toEqual(
          userPreferenceDefaults,
        )
        yield* server.current.close
      }),
  )
})
