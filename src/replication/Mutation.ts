import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventGroup, EventLog, EventRow } from "effect/eventlog"
import type { EventJournal, EventLogMessage } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import {
  buildHandler,
  guardHandler,
  type Contract,
  type Handler,
} from "./OperationHandler.ts"

/**
 * Native EventRow handler for journal-only mutations. EventRow still decodes
 * and resolves set/patch/remove; accepted operations intentionally write no
 * projection row and the durable journal stays the only authority.
 */
export const journalOnlyHandler = <
  Tag extends string,
  Fields extends Schema.Struct.Fields,
  Key extends keyof Fields & string,
  Error extends Schema.Top,
  KeySchema extends Schema.Constraint,
>(
  row: EventRow.EventRow<Tag, Fields, Key, Error, KeySchema>,
) =>
  EventRow.handler(row, {
    set: () => Effect.void,
    patch: () => Effect.void,
    remove: () => Effect.void,
  })

export interface Any {
  readonly name: string
  readonly version: number
  readonly payloadSchema: Schema.Top
  readonly successSchema: Schema.Top
  readonly rejectionSchema: Schema.Top
  readonly handler: Context.Service.Any
}

export type Payload<M extends Any> = M["payloadSchema"]["Type"]
export type Success<M extends Any> = M["successSchema"]["Type"]
export type Rejection<M extends Any> = M["rejectionSchema"]["Type"]

export type EventInput<P> = {
  readonly storeId: EventLogMessage.StoreId
  readonly entry: EventJournal.Entry
  readonly payload: P
  readonly conflicts: ReadonlyArray<{
    readonly entry: EventJournal.Entry
    readonly payload: P
  }>
}

export type NativeExecution = <A, E, R>(
  entry: EventJournal.Entry,
  effect: Effect.Effect<A, E, R>,
  event?: { readonly event: string; readonly summary: string },
) => Effect.Effect<A, E, R>

export class ClientUnavailable extends Schema.TaggedError<
  ClientUnavailable,
  { readonly brand: unique symbol }
>()("ClientWriterUnavailable", {}) {}

export class ClientMutationNotDeclared extends Schema.TaggedError<
  ClientMutationNotDeclared,
  { readonly brand: unique symbol }
>()("ClientMutationNotDeclared", {
  operation: Schema.String,
}) {}

type ClientWriterShape = {
  readonly write: <D extends Any>(
    operation: D,
    payload: Payload<D>,
  ) => Effect.Effect<
    Success<D>,
    | Rejection<D>
    | ClientUnavailable
    | ClientMutationNotDeclared
    | EventJournal.EventJournalError
  >
}

/** Private readiness-aware mutation capability supplied to resource locals. */
export class ClientWriter extends Context.Service<
  ClientWriter,
  ClientWriterShape
>()("Replication/Mutation/ClientWriter") {}

export class ClientLifecycle extends Context.Service<
  ClientLifecycle,
  {
    readonly afterApply: (operation: string) => Effect.Effect<void>
    readonly afterWrite: (operation: string) => Effect.Effect<void>
  }
>()("Replication/Mutation/ClientLifecycle") {}

export const clientLifecycleLayer = (lifecycle: ClientLifecycle["Service"]) =>
  Layer.succeed(ClientLifecycle, lifecycle)

class ClientExecution extends Context.Service<
  ClientExecution,
  {
    readonly handle: NativeExecution
    readonly lifecycle: ClientLifecycle["Service"]
  }
>()("Replication/Mutation/ClientExecution") {}

export const clientExecutionLayer = (
  handle: NativeExecution,
  lifecycle: ClientLifecycle["Service"],
) => Layer.succeed(ClientExecution, { handle, lifecycle })

type HandlerKey<Name extends string> = `Replication/Mutation/${Name}`

/**
 * Declare an event-backed mutation. The native write client does not supply
 * payload encoding services; replay decoding services come from the layer.
 * Same-name declarations can share a handler only when they use the same schema instances.
 */
export const make = <
  const Name extends string,
  const Version extends number,
  P extends Schema.Top & { readonly EncodingServices: never },
  A extends Schema.Top,
  E extends Schema.Top,
>(
  name: Name,
  options: {
    readonly version: Version
    readonly event: {
      readonly tag: NoInfer<Name>
      readonly primaryKey: (payload: P["Type"]) => string
      readonly payload: P
      readonly success: A
      readonly error: E
    }
  },
) => {
  const { event, version } = options
  if (name !== event.tag)
    throw new Error(`Mutation name must match event tag: ${name}`)
  const eventGroup = EventGroup.empty.add<Name, P, A, E>(event)
  const contract = {
    payload: event.payload,
    success: event.success,
    error: event.error,
  }
  type Execute<R> = Handler<
    EventInput<Schema.Schema.Type<P>>,
    Schema.Schema.Type<A>,
    Schema.Schema.Type<E>,
    R
  >
  const key: HandlerKey<Name> = `Replication/Mutation/${name}`
  const handler = Context.Service<{
    readonly key: HandlerKey<Name>
    readonly name: Name
    readonly resolve: (expected: Contract) => Execute<never>
  }>(key)
  const nativeLayer = EventLog.group(eventGroup, (handlers) =>
    Effect.gen(function* () {
      // The registry captures these services for decoding entries and conflicts on replay.
      yield* Effect.context<P["DecodingServices"]>()
      const { resolve } = yield* handler
      return handlers.handle(name, resolve(contract))
    }),
  )
  const clientNativeLayer = EventLog.group(eventGroup, (handlers) =>
    Effect.gen(function* () {
      yield* Effect.context<P["DecodingServices"]>()
      const { handle, lifecycle } = yield* ClientExecution
      const { resolve } = yield* handler
      const execute = resolve(contract)
      return handlers.handle(name, (input) =>
        handle(input.entry, execute(input), {
          event: name,
          summary: describePayload(input.payload),
        }).pipe(Effect.tap(() => lifecycle.afterApply(name))),
      )
    }),
  )

  return Object.freeze({
    name,
    version,
    payloadSchema: event.payload,
    successSchema: event.success,
    rejectionSchema: event.error,
    handler,
    eventGroup,
    nativeLayer,
    clientNativeLayer,
    of: <R>(implementation: Execute<R>) => implementation,
    toLayer: <R, BuildError = never, BuildRequirements = never>(
      build:
        | Execute<R>
        | Effect.Effect<Execute<R>, BuildError, BuildRequirements>,
    ) =>
      Layer.effect(
        handler,
        Effect.map(buildHandler(build), (execute) => ({
          key,
          name,
          resolve: guardHandler(key, contract, execute),
        })),
      ),
  })
}

const describePayload = (payload: unknown): string => {
  if (typeof payload !== "object" || payload === null) return "updated"
  if ("update" in payload && payload.update instanceof Uint8Array) {
    return `${payload.update.byteLength}B Yjs update`
  }
  if ("_tag" in payload && typeof payload._tag === "string") {
    return payload._tag === "patch" && "fields" in payload
      ? `patch ${JSON.stringify(payload.fields)}`
      : payload._tag
  }
  return "updated"
}
