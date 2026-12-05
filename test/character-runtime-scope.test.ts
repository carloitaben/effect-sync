import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Y from "yjs"
import { acquireCharacterLayer } from "../src/sync/CharacterRuntime.ts"

class CharacterDocument extends Context.Service<CharacterDocument, Y.Doc>()(
  "CharacterRuntimeScope/Document",
) {}

class BuildFailed extends Data.TaggedError("BuildFailed")<{}> {}

describe("CharacterRuntime layer scope", () => {
  it.effect(
    "closes referenced document resources and reacquires a distinct document",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          let finalized = 0
          const documentLayer = Layer.effect(
            CharacterDocument,
            Effect.acquireRelease(
              Effect.sync(() => new Y.Doc()),
              (doc) =>
                Effect.sync(() => {
                  finalized++
                  doc.destroy()
                }),
            ),
          )
          const first = yield* acquireCharacterLayer(documentLayer)
          const firstDoc = Context.get(first.context, CharacterDocument)
          yield* first.close
          expect(finalized).toBe(1)
          expect(firstDoc.isDestroyed).toBe(true)
          yield* first.close
          expect(finalized).toBe(1)
          const second = yield* acquireCharacterLayer(documentLayer)
          const secondDoc = Context.get(second.context, CharacterDocument)
          expect(secondDoc).not.toBe(firstDoc)
          yield* second.close
        }),
      ),
  )

  it.effect("closes a partially acquired child scope when build fails", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let finalized = 0
        const Failed = class extends Context.Service<never, never>()(
          "CharacterRuntimeScope/Failed",
        ) {}
        const layer = Layer.merge(
          Layer.effect(
            CharacterDocument,
            Effect.acquireRelease(
              Effect.sync(() => new Y.Doc()),
              () => Effect.sync(() => finalized++),
            ),
          ),
          Layer.effect(Failed, new BuildFailed()),
        )
        const exit = yield* Effect.exit(acquireCharacterLayer(layer))
        expect(Exit.isFailure(exit)).toBe(true)
        expect(finalized).toBe(1)
      }),
    ),
  )
})
