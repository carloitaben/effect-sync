import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal, EventLogServerUnencrypted } from "effect/eventlog"
import * as Result from "effect/Result"
import * as Schema from "effect/Schema"
import { TestClock } from "effect/testing"
import { storeIdFor } from "../src/character/Character.ts"
import {
  UserPreferenceAssignment,
  UserPreferenceSetting,
  preferenceStoreIdFor,
  userPreferenceDefaults,
} from "../src/preferences/Preferences.ts"
import { identities, syncRejections } from "../src/server/db/schema.ts"
import { setup } from "./setup.ts"

const testCreatedAt = new Date(0)
const testIdentity = (publicKey: string, userId: string) => ({
  publicKey,
  userId,
  signingPublicKey: "test",
  createdAt: testCreatedAt,
})

const preferenceAuthorization = Effect.gen(function* () {
  const { server } = yield* setup
  yield* server.current.db
    .insert(identities)
    .values([
      testIdentity("alice-device-a", "alice"),
      testIdentity("alice-device-b", "alice"),
      testIdentity("bob-device", "bob"),
    ])
  return { current: server.current }
})

const preferenceEntry = (
  setting: UserPreferenceSetting,
  primaryKey: string = setting,
  operation: "set" | "remove" = "set",
) => {
  const payload =
    operation === "set"
      ? UserPreferenceAssignment.set({ setting, value: true }).payload
      : UserPreferenceAssignment.remove(setting).payload
  return new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe(),
    event: "UserPreferenceAssignment.v1",
    primaryKey,
    payload: Schema.encodeSync(
      SchemaBinary.toCodec(UserPreferenceAssignment.payload),
    )(payload),
  })
}

const characterEntry = (primaryKey: string) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe(),
    event: "CharacterRow.v1",
    primaryKey,
    payload: new Uint8Array(),
  })

const expectAuthFailure = (
  effect: Effect.Effect<
    void,
    EventLogServerUnencrypted.EventLogServerAuthError
  >,
) =>
  Effect.gen(function* () {
    const result = yield* Effect.result(effect)
    expect(Result.isFailure(result)).toBe(true)
  })

describe("authorization", () => {
  it.live("records rejected-write timestamps from the Effect clock", () =>
    Effect.gen(function* () {
      const timestamp = Date.UTC(2025, 0, 2, 3, 4, 5)
      yield* TestClock.setTime(timestamp)
      const { server } = yield* setup

      yield* Effect.result(
        server.current.authorization.authorizeWrite({
          publicKey: "unknown-device",
          storeId: storeIdFor("fox"),
          entries: [],
        }),
      )

      const [rejection] = yield* server.current.db.select().from(syncRejections)
      expect(rejection?.firstAt).toEqual(new Date(timestamp))
      expect(rejection?.lastAt).toEqual(new Date(timestamp))
    }).pipe(Effect.provide(TestClock.layer())),
  )

  it.live(
    "preference stores resolve existing users and authorize only their owner",
    () =>
      Effect.gen(function* () {
        const server = yield* preferenceAuthorization
        const aliceStore = preferenceStoreIdFor("alice")
        const read = (publicKey: string, storeId: typeof aliceStore) =>
          server.current.authorization.authorizeRead({ publicKey, storeId })

        const resolved = yield* server.current.storeMapping.resolve({
          publicKey: "alice-device-a",
          storeId: aliceStore,
        })
        expect(resolved).toBe(aliceStore)
        const missing = yield* Effect.result(
          server.current.storeMapping.resolve({
            publicKey: "alice-device-a",
            storeId: preferenceStoreIdFor("missing-user"),
          }),
        )
        expect(Result.isFailure(missing)).toBe(true)
        if (Result.isFailure(missing))
          expect(missing.failure.reason).toBe("NotFound")

        yield* read("alice-device-a", aliceStore)
        yield* read("alice-device-b", aliceStore)
        yield* expectAuthFailure(read("bob-device", aliceStore))
      }),
  )

  it.live(
    "preference writes require explicit assignments in the matching store",
    () =>
      Effect.gen(function* () {
        const server = yield* preferenceAuthorization
        const storeId = preferenceStoreIdFor("alice")
        const write = (
          publicKey: string,
          targetStore: typeof storeId,
          entry: EventJournal.Entry,
        ) =>
          server.current.authorization.authorizeWrite({
            publicKey,
            storeId: targetStore,
            entries: [entry],
          })
        const rejectWrite = (
          entry: EventJournal.Entry,
          targetStore: typeof storeId = storeId,
        ) => expectAuthFailure(write("alice-device-a", targetStore, entry))

        yield* write(
          "alice-device-a",
          storeId,
          preferenceEntry("showMatureContent"),
        )
        yield* write(
          "alice-device-b",
          storeId,
          preferenceEntry("blurSensitiveImages"),
        )
        yield* expectAuthFailure(
          write("bob-device", storeId, preferenceEntry("showMatureContent")),
        )
        yield* rejectWrite(
          preferenceEntry("showMatureContent", "blurSensitiveImages"),
        )
        yield* rejectWrite(
          preferenceEntry("showMatureContent", "showMatureContent", "remove"),
        )
        yield* rejectWrite(characterEntry("fox"))
        yield* rejectWrite(
          preferenceEntry("showMatureContent", "fox"),
          storeIdFor("fox"),
        )

        expect(Schema.is(UserPreferenceSetting)("otherSetting")).toBe(false)
        expect(userPreferenceDefaults).toEqual({
          showMatureContent: false,
          blurSensitiveImages: true,
          showUnlistedCharacters: false,
        })
      }),
  )
})
