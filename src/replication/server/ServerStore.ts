import * as Effect from "effect/Effect"
import { EventLog, EventLogServerUnencrypted as Native } from "effect/eventlog"
import type { EventGroup } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Definition from "../Definition.ts"
import type * as Mutation from "../Mutation.ts"

type Authorization = Native.EventLogServerAuthorization["Service"]
type Hook<K extends keyof Authorization, R> = (
  input: Parameters<Authorization[K]>[0],
) => Effect.Effect<void, Native.EventLogServerAuthError, R>

export interface DefinitionInput {
  readonly mutations: ReadonlyArray<
    {
      readonly eventGroup: EventGroup.AnyWithProps
      // The concrete native layer retains its own error and requirement channels.
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
      readonly nativeLayer: Layer.Layer<never, unknown, unknown>
    } & Mutation.Any
  >
}

export interface Options<
  D extends DefinitionInput,
  AccessR = never,
  MutationR = never,
  ReadR = never,
  CE = never,
  CR = never,
> {
  readonly definition: D
  readonly authorizeAccess: Hook<"authorizeIdentity", AccessR>
  readonly authorizeMutation: Hook<"authorizeWrite", MutationR>
  readonly authorizeRead: Hook<"authorizeRead", ReadR>
  /** Native compactors register in the same scoped registry as the handlers. */
  readonly compaction?: Layer.Layer<never, CE, CR>
}

export const layer = <
  D extends DefinitionInput,
  AccessR,
  MutationR,
  ReadR,
  CE = never,
  CR = never,
>(
  options: Options<D, AccessR, MutationR, ReadR, CE, CR>,
) => {
  const authorization = Layer.effect(
    Native.EventLogServerAuthorization,
    Effect.gen(function* () {
      const context = yield* Effect.context<AccessR | MutationR | ReadR>()
      return Native.EventLogServerAuthorization.of({
        authorizeIdentity: (input) =>
          Effect.provideContext(options.authorizeAccess(input), context),
        authorizeWrite: (input) =>
          Effect.provideContext(options.authorizeMutation(input), context),
        authorizeRead: (input) =>
          Effect.provideContext(options.authorizeRead(input), context),
      })
    }),
  )
  const nativeHandlers = Layer.mergeAll(
    // Preserve the concrete mutation union through the structural definition projection.
    Definition.eventLogHandlers<D["mutations"][number]>(options.definition),
    options.compaction ?? Layer.empty,
    authorization,
  )

  // Effect's native write path can persist a declared event without a handler.
  // Check the completed registry before exposing it to direct writers or RPC.
  const verifyHandlers = Layer.effectDiscard(
    Effect.gen(function* () {
      const { handlers } = yield* EventLog.Registry
      const seen = new Set<string>()
      for (const { events } of Definition.eventLogSchema(options.definition)
        .groups) {
        for (const [tag, event] of Object.entries(events)) {
          if (seen.has(tag))
            throw new Error(`Invalid server definition: duplicate event ${tag}`)
          seen.add(tag)
          const registered = handlers.get(tag)
          if (registered === undefined || registered.event !== event)
            throw new Error(
              `Invalid server definition: missing matching native handler for ${tag}`,
            )
        }
      }
    }),
  )
  return verifyHandlers.pipe(
    Layer.provideMerge(nativeHandlers),
    Layer.provideMerge(Native.layerServer),
  )
}
