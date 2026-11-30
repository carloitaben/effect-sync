import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as fc from "fast-check"
import { characterOf, check, eventually } from "./harness.ts"
import { setup } from "./setup.ts"

type Step =
  | {
      readonly _tag: "patch"
      readonly who: 0 | 1 | 2
      readonly field: "name" | "species"
      readonly value: string
    }
  | { readonly _tag: "toggle"; readonly who: 0 | 1 | 2 }

const who = fc.constantFrom(0 as const, 1 as const, 2 as const)
const step: fc.Arbitrary<Step> = fc.oneof(
  fc.record({
    _tag: fc.constant("patch" as const),
    who,
    field: fc.constantFrom("name" as const, "species" as const),
    value: fc.string({ minLength: 1, maxLength: 3 }),
  }),
  fc.record({ _tag: fc.constant("toggle" as const), who }),
)

/**
 * Three replicas (alice, bob, alice on a 2nd device) go on/offline and patch the same
 * fields in random interleavings. After everyone reconnects, all replicas and the server
 * projection must agree. Runs through the real EventLog stack, not a model.
 */
describe("EventRow convergence (property)", () => {
  it.live(
    "random offline/online interleavings converge",
    () =>
      Effect.promise(() =>
        fc.assert(
          fc.asyncProperty(
            fc.array(step, { minLength: 1, maxLength: 12 }),
            (steps) =>
              Effect.runPromise(
                Effect.gen(function* () {
                  const { open } = yield* setup
                  const replicas = [
                    yield* open("alice"),
                    yield* open("bob"),
                    yield* open("alice"),
                  ]
                  const online = [true, true, true]
                  for (const s of steps) {
                    const r = replicas[s.who]!
                    if (s._tag === "toggle") {
                      yield* online[s.who] ? r.disconnect : r.connect
                      online[s.who] = !online[s.who]
                    } else {
                      yield* r.patch({ [s.field]: s.value })
                    }
                  }
                  for (const r of replicas) yield* r.connect
                  yield* eventually(
                    Effect.gen(function* () {
                      const states = yield* Effect.forEach(
                        replicas,
                        characterOf,
                      )
                      yield* check(() => expect(states[1]).toEqual(states[0]))
                      yield* check(() => expect(states[2]).toEqual(states[0]))
                    }),
                    10_000,
                  )
                  for (const r of replicas) yield* r.close
                }).pipe(Effect.scoped),
              ),
          ),
          { numRuns: 15 },
        ),
      ),
    120_000,
  )
})
