import { describe, expect, it } from "@effect/vitest"
import { and, eq, sql } from "drizzle-orm"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import {
  EventJournal,
  EventLogMessage,
  EventLogServerUnencrypted,
} from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Result from "effect/Result"
import * as Schema from "effect/Schema"
import { TestClock } from "effect/testing"
import {
  CharacterDocumentUpdated,
  CharacterRow,
  storeIdFor,
} from "../src/character/Character.ts"
import { characterAuthorization } from "../src/character/CharacterServer.ts"
import {
  UserPreferenceAssignment,
  UserPreferenceSetting,
  preferenceStoreIdFor,
  userPreferenceDefaults,
} from "../src/preferences/Preferences.ts"
import { Database } from "../src/server/db/Database.ts"
import {
  characterAccess,
  characterProjection,
  identities,
  syncRejections,
} from "../src/server/db/schema.ts"
import { characterOf, check, eventually } from "./harness.ts"
import { bio, setup } from "./setup.ts"

const testCreatedAt = new Date(0)
// The rejection table stores plain SQLite Date columns: this instant is data, not Effect clock state.
const rejectionAt = new Date(Date.UTC(2025, 0, 2, 3, 4, 5))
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

const arbitraryEntry = (
  event: string,
  primaryKey: string,
  payload: Uint8Array,
) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe(),
    event,
    primaryKey,
    payload,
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
  it.live(
    "rejects unknown, cross-domain, malformed, and mismatched character entries",
    () =>
      Effect.gen(function* () {
        const { current } = yield* preferenceAuthorization
        const storeId = storeIdFor("fox")
        const mismatchedCharacterPayload = yield* Schema.encodeEffect(
          SchemaBinary.toCodec(CharacterRow.payload),
        )(
          CharacterRow.set({
            id: "another-character",
            name: "Other",
            species: "fox",
            status: "active",
            isArchived: false,
          }).payload,
        )
        const mismatchedKeyPayload = yield* Schema.encodeEffect(
          SchemaBinary.toCodec(CharacterRow.payload),
        )(
          CharacterRow.set({
            id: "fox",
            name: "Fox",
            species: "fox",
            status: "active",
            isArchived: false,
          }).payload,
        )
        const mismatchedDocumentPayload = yield* Schema.encodeEffect(
          SchemaBinary.toCodec(CharacterDocumentUpdated),
        )({ characterId: "another-character", update: new Uint8Array([1]) })
        const invalid = [
          characterEntry("fox"),
          arbitraryEntry("Unregistered.v1", "fox", new Uint8Array()),
          preferenceEntry("showMatureContent"),
          arbitraryEntry(CharacterRow.tag, "fox", mismatchedCharacterPayload),
          arbitraryEntry(
            CharacterRow.tag,
            "another-character",
            mismatchedKeyPayload,
          ),
          arbitraryEntry(
            "CharacterDocumentUpdated.v1",
            "fox",
            mismatchedDocumentPayload,
          ),
        ]
        for (const entry of invalid)
          yield* expectAuthFailure(
            current.authorization.authorizeWrite({
              publicKey: "alice-device-a",
              storeId,
              entries: [entry],
            }),
          )
      }),
  )

  it.live(
    "rejects malformed, unknown, and cross-domain preference entries",
    () =>
      Effect.gen(function* () {
        const { current } = yield* preferenceAuthorization
        const storeId = preferenceStoreIdFor("alice")
        const invalid = [
          arbitraryEntry("Unknown.v1", "showMatureContent", new Uint8Array()),
          arbitraryEntry(
            "CharacterRow.v1",
            "showMatureContent",
            new Uint8Array(),
          ),
          arbitraryEntry(
            "UserPreferenceAssignment.v1",
            "showMatureContent",
            new Uint8Array(),
          ),
        ]
        for (const entry of invalid)
          yield* expectAuthFailure(
            current.authorization.authorizeWrite({
              publicKey: "alice-device-a",
              storeId,
              entries: [entry],
            }),
          )
        yield* expectAuthFailure(
          current.authorization.authorizeRead({
            publicKey: "bob-device",
            storeId,
          }),
        )
        yield* expectAuthFailure(
          current.authorization.authorizeWrite({
            publicKey: "bob-device",
            storeId,
            entries: [preferenceEntry("showMatureContent")],
          }),
        )
      }),
  )

  it.live(
    "validates access-query role rows without converting schema errors to auth failures",
    () =>
      Effect.gen(function* () {
        const { server } = yield* setup
        yield* server.current.db
          .insert(identities)
          .values(testIdentity("alice-device-a", "alice"))
        yield* expectAuthFailure(
          server.current.authorization.authorizeRead({
            publicKey: "alice-device-a",
            storeId: storeIdFor("not-a-member"),
          }),
        )
        yield* server.current.db.run(
          sql`UPDATE character_access SET role = 'corrupt' WHERE characterId = 'fox' AND userId = 'alice'`,
        )

        const exit = yield* characterAuthorization
          .authorizeRead("alice-device-a", "fox")
          .pipe(Effect.provideService(Database, server.current.db), Effect.exit)
        expect(Exit.isFailure(exit)).toBe(true)
        expect(
          Exit.isFailure(exit) && exit.cause.reasons.some(Cause.isDieReason),
        ).toBe(true)
        const boundary = yield* Effect.exit(
          server.current.authorization.authorizeRead({
            publicKey: "alice-device-a",
            storeId: storeIdFor("fox"),
          }),
        )
        expect(
          Exit.isFailure(boundary) &&
            boundary.cause.reasons.some(Cause.isDieReason),
        ).toBe(true)
      }),
  )

  it.live(
    "denies malformed store IDs without treating them as valid targets",
    () =>
      Effect.gen(function* () {
        const { current } = yield* preferenceAuthorization
        const malformedStoreIds = [
          EventLogMessage.StoreId.make(""),
          EventLogMessage.StoreId.make("unknown:fox"),
          EventLogMessage.StoreId.make("character:"),
          EventLogMessage.StoreId.make("preferences:"),
        ]

        for (const storeId of malformedStoreIds) {
          yield* expectAuthFailure(
            current.authorization.authorizeRead({
              publicKey: "alice-device-a",
              storeId,
            }),
          )
          yield* expectAuthFailure(
            current.authorization.authorizeWrite({
              publicKey: "alice-device-a",
              storeId,
              entries: [],
            }),
          )
        }

        yield* expectAuthFailure(
          current.authorization.authorizeRead({
            publicKey: "bob-device",
            storeId: preferenceStoreIdFor("alice"),
          }),
        )
      }),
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

  it.live("records rejected-write timestamps from the Effect clock", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(rejectionAt.getTime())
      const { server } = yield* setup

      yield* Effect.result(
        server.current.authorization.authorizeWrite({
          publicKey: "unknown-device",
          storeId: storeIdFor("fox"),
          entries: [],
        }),
      )

      const [rejection] = yield* server.current.db.select().from(syncRejections)
      expect(rejection?.firstAt).toEqual(rejectionAt)
      expect(rejection?.lastAt).toEqual(rejectionAt)
    }).pipe(Effect.provide(TestClock.layer())),
  )

  it.live(
    "H: a viewer's writes are rejected by the server, shared state unchanged",
    () =>
      Effect.gen(function* () {
        const { open, server } = yield* setup
        const alice = yield* open("alice")
        const charlie = yield* open("charlie")

        yield* charlie.patch({ name: "Charlie was here" })
        charlie.doc.getText("bio").insert(0, "HACKED ")

        // The server refuses the batch and records why.
        yield* eventually(
          Effect.gen(function* () {
            const rows = yield* server.current.db.select().from(syncRejections)
            yield* check(() =>
              expect(rows.some((r) => r.userId === "charlie")).toBe(true),
            )
          }),
        )
        // Reading still works for Charlie: a later owner edit reaches them.
        yield* alice.patch({ species: "Arctic fox" })
        yield* eventually(
          Effect.flatMap(characterOf(charlie), (c) =>
            check(() => expect(c?.species).toBe("Arctic fox")),
          ),
        )

        // Shared state (other replicas + server projection) never saw Charlie's writes.
        const aliceCharacter = yield* characterOf(alice)
        expect(aliceCharacter?.name).toBe("Fox")
        expect(bio(alice)).toBe("A fox with blue eyes.")
        const [row] = yield* server.current.db
          .select()
          .from(characterProjection)
          .where(eq(characterProjection.id, "fox"))
        expect(row?.name).toBe("Fox")

        // Observed client behaviour: Charlie's own replica keeps the rejected edits applied
        // ("contaminated"), and they stay pending forever: EventLog retries the batch.
        const charlieCharacter = yield* characterOf(charlie)
        expect(charlieCharacter?.name).toBe("Charlie was here")
        expect(bio(charlie)).toContain("HACKED")
        const charliePending = yield* charlie.countPending
        expect(charliePending).toBe(2)
      }),
  )

  it.live(
    "I: revoked while offline → queued edits rejected and the store is blocked",
    () =>
      Effect.gen(function* () {
        const { open, server } = yield* setup
        const alice = yield* open("alice")
        const bob = yield* open("bob")
        const setRole = (role: "owner" | "viewer") =>
          server.current.db
            .update(characterAccess)
            .set({ role })
            .where(
              and(
                eq(characterAccess.characterId, "fox"),
                eq(characterAccess.userId, "alice"),
              ),
            )

        yield* alice.disconnect
        yield* alice.patch({ name: "Alice offline edit" })
        alice.doc.getText("bio").insert(0, "Offline ")
        yield* setRole("viewer")
        yield* alice.connect

        yield* eventually(
          Effect.gen(function* () {
            const rows = yield* server.current.db
              .select()
              .from(syncRejections)
              .where(eq(syncRejections.userId, "alice"))
            yield* check(() => expect(rows.length).toBeGreaterThan(0))
          }),
        )
        // Accepted shared state is unchanged.
        expect((yield* characterOf(bob))?.name).toBe("Fox")
        expect(bio(bob)).toBe("A fox with blue eyes.")

        // Poison pill: uploads are all-or-nothing per store, so nothing Alice writes from now
        // on is uploaded, while downloads keep working.
        yield* bob.patch({ species: "Fennec" })
        yield* eventually(
          Effect.flatMap(characterOf(alice), (c) =>
            check(() => expect(c?.species).toBe("Fennec")),
          ),
        )
        const alicePending = yield* alice.countPending
        expect(alicePending).toBe(2)

        // Re-granting unblocks the queue, and the old edits land — there is no expiry.
        yield* setRole("owner")
        yield* eventually(
          Effect.flatMap(characterOf(bob), (c) =>
            check(() => expect(c?.name).toBe("Alice offline edit")),
          ),
          20_000,
        )
        yield* eventually(
          check(() => expect(bio(bob)).toBe("Offline A fox with blue eyes.")),
        )
      }),
  )
})
