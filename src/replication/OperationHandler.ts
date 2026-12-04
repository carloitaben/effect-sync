import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import type * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"

export type Handler<Input, A, E, R> = (input: Input) => Effect.Effect<A, E, R>

export interface Contract {
  readonly payload: Schema.Top
  readonly success: Schema.Top
  readonly error: Schema.Top
}

/** Sharing a service key requires the same schema instances, not just the same types. */
export const guardHandler =
  <Input, A, E>(
    key: string,
    contract: Contract,
    execute: Handler<Input, A, E, never>,
  ) =>
  (expected: Contract): Handler<Input, A, E, never> => {
    for (const part of ["payload", "success", "error"] as const) {
      if (contract[part] !== expected[part])
        throw new Error(
          `Incompatible handler contract for ${key}: ${part} schema differs`,
        )
    }
    return execute
  }

/** Capture layer dependencies, but acquire and release a fresh scope per call. */
export const buildHandler = <Input, A, E, R, BuildError, BuildRequirements>(
  build:
    | Handler<Input, A, E, R>
    | Effect.Effect<Handler<Input, A, E, R>, BuildError, BuildRequirements>,
) =>
  Effect.gen(function* () {
    const context = (yield* Effect.context<R>()).pipe(Context.omit(Scope.Scope))
    const implementation = Effect.isEffect(build) ? yield* build : build
    return (input: Input): Effect.Effect<A, E> =>
      Effect.suspend(() => implementation(input)).pipe(
        Effect.scoped,
        Effect.provideContext(context),
      )
  })
