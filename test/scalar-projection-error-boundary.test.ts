import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog, EventLogEncryption } from "effect/eventlog"
import * as Schema from "effect/Schema"
import {
  makeCharacterScalarProjector,
  ScalarProjectionReplayFailed,
} from "../src/character/ScalarProjection.ts"

describe("scalar projection error boundary", () => {
  it.live("tags replay failures while retaining the original cause", () =>
    Effect.gen(function* () {
      const identity = yield* EventLog.makeIdentity
      const project = yield* makeCharacterScalarProjector(identity, "fox")
      const payloadFailure = new Uint8Array([0xff])
      const entry = new EventJournal.Entry({
        id: EventJournal.makeEntryIdUnsafe({ msecs: 1000 }),
        event: "CharacterRow.v1",
        primaryKey: "fox",
        payload: payloadFailure,
      })

      const failure = yield* Effect.flip(project([entry]))
      expect(failure).toBeInstanceOf(ScalarProjectionReplayFailed)
      expect(failure.characterId).toBe("fox")
      expect(Schema.isSchemaError(failure.cause)).toBe(true)
    }).pipe(Effect.provide(EventLogEncryption.layerSubtle)),
  )
})
