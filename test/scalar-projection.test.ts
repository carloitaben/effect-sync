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
  const project = yield* makeCharacterScalarProjector(
    identity,
    "fox",
    Option.none(),
  )
  const encodeCharacter = Schema.encodeSync(
    SchemaBinary.toCodec(CharacterRow.payload),
  )
  const encodePreference = Schema.encodeSync(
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
  const set = entry(
    EventJournal.makeEntryIdUnsafe({ msecs: 1000 }),
    "CharacterRow.v1",
    "fox",
    encodeCharacter(CharacterRow.set(row).payload),
  )
  const patch = entry(
    EventJournal.makeEntryIdUnsafe({ msecs: 2000 }),
    "CharacterRow.v1",
    "fox",
    encodeCharacter(CharacterRow.patch("fox", { name: "Vixen" }).payload),
  )
  const projectSeeded = (seed: typeof row) =>
    makeCharacterScalarProjector(identity, "fox", Option.some(seed))
  const remove = entry(
    EventJournal.makeEntryIdUnsafe({ msecs: 3000 }),
    "CharacterRow.v1",
    "fox",
    encodeCharacter(CharacterRow.remove("fox").payload),
  )
  return {
    identity,
    project,
    projectSeeded,
    entry,
    row,
    set,
    patch,
    remove,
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
        const older = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 1500 }),
          event: "CharacterRow.v1",
          primaryKey: "fox",
          payload: f.encodeCharacter(
            CharacterRow.patch("fox", { species: "arctic fox" }).payload,
          ),
        })
        const newer = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 2500 }),
          event: "CharacterRow.v1",
          primaryKey: "fox",
          payload: f.encodeCharacter(
            CharacterRow.patch("fox", { name: "Vixen" }).payload,
          ),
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
      expect(yield* f.project([])).toEqual(Option.none())
      expect(yield* f.project([f.remove, f.set])).toEqual(Option.none())
    }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )

  it.live(
    "composes a patch-only journal over the explicit trusted snapshot seed",
    () =>
      Effect.gen(function* () {
        const f = yield* fixture
        const project = yield* f.projectSeeded(f.row)
        const result = yield* project([f.patch])
        expect(Option.getOrThrow(result)).toEqual({
          ...f.row,
          name: "Vixen",
        })
        const empty = yield* f.projectSeeded(f.row)
        expect(Option.getOrThrow(yield* empty([]))).toEqual(f.row)
      }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )

  it.live(
    "a journal removal tombstones the seed and later patches do not resurrect it",
    () =>
      Effect.gen(function* () {
        const f = yield* fixture
        const project = yield* f.projectSeeded(f.row)
        const resurrect = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 4000 }),
          event: "CharacterRow.v1",
          primaryKey: "fox",
          payload: f.encodeCharacter(
            CharacterRow.patch("fox", { name: "Resurrected" }).payload,
          ),
        })
        expect(yield* project([f.remove])).toEqual(Option.none())
        expect(yield* project([f.remove, resurrect])).toEqual(Option.none())
      }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )

  it.live(
    "late older same-field patches lose to newer patches over the seed",
    () =>
      Effect.gen(function* () {
        const f = yield* fixture
        const project = yield* f.projectSeeded(f.row)
        const older = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 1500 }),
          event: "CharacterRow.v1",
          primaryKey: "fox",
          payload: f.encodeCharacter(
            CharacterRow.patch("fox", { name: "Older name" }).payload,
          ),
        })
        const result = yield* project([f.patch, older])
        expect(Option.getOrThrow(result)).toEqual({
          ...f.row,
          name: "Vixen",
        })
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
      const preference = f.entry(
        EventJournal.makeEntryIdUnsafe({ msecs: 1200 }),
        "UserPreferenceAssignment.v1",
        "showMatureContent",
        f.encodePreference(
          UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: true,
          }).payload,
        ),
      )
      const entries = [document, preference, f.set]
      const before = [...entries]
      expect(Option.getOrThrow(yield* f.project(entries))).toEqual(f.row)
      expect(entries).toEqual(before)
    }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )
})
