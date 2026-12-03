import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import type * as Scope from "effect/Scope"
import {
  buildHandler,
  guardHandler,
  type Contract,
  type Handler,
} from "./OperationHandler.ts"

export interface Any {
  readonly name: string
  readonly payloadSchema: Schema.Top
  readonly successSchema: Schema.Top
  readonly errorSchema: Schema.Top
  readonly handler: Context.Key<
    unknown,
    {
      readonly resolve: (
        expected: Contract,
      ) => Handler<never, unknown, unknown, never>
    }
  >
}

type HandlerKey<Name extends string> = `Replication/Query/${Name}`

/**
 * Resolve a query handler before execution.
 * @throws If the provider is missing or uses different schema instances.
 */
export const resolve = <
  I,
  Execute extends Handler<never, unknown, unknown, never>,
>(
  query: Pick<Any, "payloadSchema" | "successSchema" | "errorSchema"> & {
    readonly handler: Context.Key<
      I,
      { readonly resolve: (expected: Contract) => Execute }
    >
  },
  context: Context.Context<NoInfer<I>>,
): Execute =>
  Context.get(context, query.handler).resolve({
    payload: query.payloadSchema,
    success: query.successSchema,
    error: query.errorSchema,
  })

export function make<
  const Name extends string,
  P extends Schema.Top = typeof Schema.Void,
  A extends Schema.Top = typeof Schema.Void,
  E extends Schema.Top = typeof Schema.Never,
>(
  name: Name,
  options: {
    readonly payload?: P
    readonly success?: A
    readonly error?: E
  },
): Query<Name, P, A, E>
export function make(
  name: string,
  options: {
    readonly payload?: Schema.Top
    readonly success?: Schema.Top
    readonly error?: Schema.Top
  },
): Query<string, Schema.Top, Schema.Top, Schema.Top> {
  const key: HandlerKey<string> = `Replication/Query/${name}`
  const handler =
    Context.Service<HandlerService<string, Schema.Top, Schema.Top, Schema.Top>>(
      key,
    )
  const contract = {
    payload: options.payload ?? Schema.Void,
    success: options.success ?? Schema.Void,
    error: options.error ?? Schema.Never,
  }
  const query: Query<string, Schema.Top, Schema.Top, Schema.Top> = {
    name,
    payloadSchema: contract.payload,
    successSchema: contract.success,
    errorSchema: contract.error,
    handler,
    toLayer: (build) =>
      Layer.effect(
        handler,
        Effect.map(buildHandler(build), (execute) => ({
          key,
          name,
          resolve: guardHandler(key, contract, execute),
        })),
      ),
  }
  return Object.freeze(query)
}

type Execute<
  P extends Schema.Top,
  A extends Schema.Top,
  E extends Schema.Top,
  R,
> = Handler<{ readonly payload: P["Type"] }, A["Type"], E["Type"], R>

interface HandlerService<
  Name extends string,
  P extends Schema.Top,
  A extends Schema.Top,
  E extends Schema.Top,
> {
  readonly key: HandlerKey<Name>
  readonly name: Name
  readonly resolve: (expected: Contract) => Execute<P, A, E, never>
}

interface Query<
  Name extends string,
  P extends Schema.Top,
  A extends Schema.Top,
  E extends Schema.Top,
> {
  readonly name: Name
  readonly payloadSchema: P
  readonly successSchema: A
  readonly errorSchema: E
  readonly handler: Context.Service<
    HandlerService<Name, P, A, E>,
    HandlerService<Name, P, A, E>
  >
  readonly toLayer: <R, BuildError = never, BuildRequirements = never>(
    build:
      | Execute<P, A, E, R>
      | Effect.Effect<Execute<P, A, E, R>, BuildError, BuildRequirements>,
  ) => Layer.Layer<
    HandlerService<Name, P, A, E>,
    BuildError,
    Exclude<R | BuildRequirements, Scope.Scope>
  >
}
