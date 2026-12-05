import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { SchemaBinary } from "effect/encoding"
import { EventJournal, EventLog, EventLogEncryption } from "effect/eventlog"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import { CharacterRow } from "../src/character/Character.ts"
import { makeCharacterScalarProjector } from "../src/character/ScalarProjection.ts"
import { UserPreferenceAssignment } from "../src/preferences/Preferences.ts"

const fixture = Effect.gen(function* () {
  const identity = yield* EventLog.makeIdentity
  const project = yield* makeCharacterScalarProjector(identity, "fox")
  const encodeCharacter = Schema.encodeEffect(
    SchemaBinary.toCodec(CharacterRow.payload),
  )
  const encodePreference = Schema.encodeEffect(
    SchemaBinary.toCodec(UserPreferenceAssignment.payload),
  )
  const entry = (
    id: EventJournal.EntryId,
    event: string,
    primaryKey: string,
    payload: Uint8Array,
  ) => new EventJournal.Entry({ id, event, primaryKey, payload })
  const row = {
    id: "fox",
    name: "Fox",
    species: "red fox",
    status: "draft" as const,
    isArchived: false,
  }
  const setPayload = yield* encodeCharacter(CharacterRow.set(row).payload)
  const patchPayload = yield* encodeCharacter(
    CharacterRow.patch("fox", { name: "Vixen" }).payload,
  )
  const set = entry(
    EventJournal.makeEntryIdUnsafe({ msecs: 1000 }),
    "CharacterRow.v1",
    "fox",
    setPayload,
  )
  const patch = entry(
    EventJournal.makeEntryIdUnsafe({ msecs: 2000 }),
    "CharacterRow.v1",
    "fox",
    patchPayload,
  )
  return {
    identity,
    project,
    entry,
    row,
    set,
    patch,
    encodeCharacter,
    encodePreference,
  }
})

describe("character scalar projection", () => {
  it.live(
    "replays native set and per-field LWW patches independent of arrival order",
    () =>
      Effect.gen(function* () {
        const f = yield* fixture
        const entries = [f.patch, f.set]
        const before = [...entries]
        const result = yield* f.project(entries)
        expect(Option.getOrThrow(result)).toEqual({ ...f.row, name: "Vixen" })
        expect(entries).toEqual(before)
      }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )

  it.live(
    "newer conflicting patch wins and repeated entries are idempotent",
    () =>
      Effect.gen(function* () {
        const f = yield* fixture
        const olderPayload = yield* f.encodeCharacter(
          CharacterRow.patch("fox", { species: "arctic fox" }).payload,
        )
        const newerPayload = yield* f.encodeCharacter(
          CharacterRow.patch("fox", { name: "Vixen" }).payload,
        )
        const older = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 1500 }),
          event: "CharacterRow.v1",
          primaryKey: "fox",
          payload: olderPayload,
        })
        const newer = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 2500 }),
          event: "CharacterRow.v1",
          primaryKey: "fox",
          payload: newerPayload,
        })
        const entries = [newer, f.set, older]
        const once = yield* f.project(entries)
        const twice = yield* f.project(entries)
        expect(once).toEqual(twice)
        expect(Option.getOrThrow(twice)).toEqual({
          ...f.row,
          species: "arctic fox",
          name: "Vixen",
        })
      }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )

  it.live("remove leaves no row; empty history returns None", () =>
    Effect.gen(function* () {
      const f = yield* fixture
      const removedPayload = yield* f.encodeCharacter(
        CharacterRow.remove("fox").payload,
      )
      const removed = new EventJournal.Entry({
        id: EventJournal.makeEntryIdUnsafe({ msecs: 3000 }),
        event: "CharacterRow.v1",
        primaryKey: "fox",
        payload: removedPayload,
      })
      const emptyHistory = yield* f.project([])
      expect(emptyHistory).toEqual(Option.none())
      const removedHistory = yield* f.project([removed, f.set])
      expect(removedHistory).toEqual(Option.none())
    }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )

  it.live("ignores document and preference events before decoding them", () =>
    Effect.gen(function* () {
      const f = yield* fixture
      const document = f.entry(
        EventJournal.makeEntryIdUnsafe({ msecs: 1100 }),
        "CharacterDocumentUpdated.v1",
        "fox",
        new Uint8Array([0, 0]),
      )
      const preferencePayload = yield* f.encodePreference(
        UserPreferenceAssignment.set({
          setting: "showMatureContent",
          value: true,
        }).payload,
      )
      const preference = f.entry(
        EventJournal.makeEntryIdUnsafe({ msecs: 1200 }),
        "UserPreferenceAssignment.v1",
        "showMatureContent",
        preferencePayload,
      )
      const entries = [document, preference, f.set]
      const before = [...entries]
      const result = yield* f.project(entries)
      expect(Option.getOrThrow(result)).toEqual(f.row)
      expect(entries).toEqual(before)
    }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )
})
