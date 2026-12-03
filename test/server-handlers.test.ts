import { describe, expect, it } from "@effect/vitest"
import { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Result from "effect/Result"
import { expectTypeOf } from "vitest"
import { CharacterPersistenceError } from "../src/character/Character.ts"
import {
  CharacterServerHandlers,
  mapProjectionError,
} from "../src/character/CharacterServer.ts"
import { layer, layerStore } from "../src/server/ApplicationReplicaServer.ts"
import { Database } from "../src/server/db/Database.ts"

class UnrelatedError extends Data.TaggedError("UnrelatedError") {}

it("keeps Database an input to the projection and server layers", () => {
  expectTypeOf<
    Layer.Services<typeof CharacterServerHandlers>
  >().toEqualTypeOf<Database>()
  expectTypeOf<Database>().toExtend<Layer.Services<typeof layer>>()
  expectTypeOf<Database>().toExtend<Layer.Services<typeof layerStore>>()
})

describe("CharacterServer.mapProjectionError", () => {
  it.live("maps Drizzle query errors to CharacterPersistenceError", () =>
    Effect.gen(function* () {
      const result = yield* Effect.result(
        mapProjectionError(
          Effect.fail(
            new EffectDrizzleQueryError({
              query: "select",
              params: undefined,
              cause: new Error("db failed"),
            }),
          ),
        ),
      )

      expect(Result.isFailure(result)).toBe(true)
      if (Result.isFailure(result)) {
        expect(result.failure).toBeInstanceOf(CharacterPersistenceError)
        expect(result.failure.message).toBe("Character persistence failed")
      }
    }),
  )

  it.live("preserves unrelated typed errors", () =>
    Effect.gen(function* () {
      const error = new UnrelatedError()
      const result = yield* Effect.result(
        mapProjectionError(Effect.fail(error)),
      )

      expect(Result.isFailure(result)).toBe(true)
      if (Result.isFailure(result)) expect(result.failure).toBe(error)
    }),
  )
})
