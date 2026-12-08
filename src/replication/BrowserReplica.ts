import type { IndexedDbVersion } from "@effect/platform-browser"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog } from "effect/eventlog"
import type { EventGroup, EventLogMessage } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Ref from "effect/Ref"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import type * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { ProjectionDatabase } from "./browser/AccountProjection.ts"
import type { AccountProjection } from "./browser/AccountProjection.ts"
import * as Definition from "./Definition.ts"
import { replayNothing } from "./JournalReplay.ts"
import * as Mutation from "./Mutation.ts"
import type { ProjectionRuntimeShape } from "./projection/ProjectionRuntime.ts"
import * as Query from "./Query.ts"
import * as Replica from "./Replica.ts"
import type { ReplicaPlatform } from "./ReplicaPlatform.ts"

export class Owner extends Context.Service<
  Owner,
  {
    readonly userId: string
    readonly platform: ReplicaPlatform
    readonly options?: Replica.ReplicaOpenOptions
  }
>()("BrowserReplica/Owner") {}

const makeBoundOwner = (
  account: Owner["Service"],
  config: Replica.NativeResource,
) => ({ account, config })

export class BoundOwner extends Context.Service<
  BoundOwner,
  ReturnType<typeof makeBoundOwner>
>()("BrowserReplica/BoundOwner") {}

export const bindOwner = <E, R>(
  account: Layer.Layer<Owner, E, R>,
  config: (userId: string) => Replica.NativeResource,
) =>
  Layer.effect(
    BoundOwner,
    Effect.map(Owner, (account) =>
      makeBoundOwner(account, config(account.userId)),
    ),
  ).pipe(Layer.provide(account))

export const accountResource = <E, R>(
  layer: Layer.Layer<Owner, E, R>,
  options: Pick<Replica.NativeResource, "resource" | "compaction"> & {
    readonly name: string
  },
) =>
  bindOwner(layer, (userId) => ({
    resource: options.resource,
    resourceKey: userId,
    identityStorageKey: `${options.name}-eventlog-identity:${userId}`,
    compaction: options.compaction,
    syncPolicy: { _tag: "AlwaysOnline" },
  }))

const controls = (
  native: Pick<
    Effect.Success<ReturnType<typeof Replica.openLog>>,
    | "storeId"
    | "identity"
    | "sync"
    | "diagnostics"
    | "connect"
    | "disconnect"
    | "setAccessAllowed"
    | "countPending"
  >,
) => ({
  storeId: native.storeId,
  identity: native.identity,
  sync: SubscriptionRef.get(native.sync),
  syncChanges: SubscriptionRef.changes(native.sync),
  diagnostics: SubscriptionRef.get(native.diagnostics),
  diagnosticChanges: SubscriptionRef.changes(native.diagnostics),
  connect: native.connect,
  disconnect: native.disconnect,
  setAccessAllowed: native.setAccessAllowed,
  countPending: native.countPending,
})

const publicContext = <Services>(context: Context.Context<Services>) =>
  context.pipe(
    Context.omit(
      EventLog.EventLog,
      EventLog.Registry,
      EventJournal.EventJournal,
    ),
  )

export class Controls extends Context.Service<
  Controls,
  ReturnType<typeof controls>
>()("BrowserReplica/Controls") {}

export class UnknownSpace extends Schema.TaggedError<
  UnknownSpace,
  { readonly brand: unique symbol }
>()("UnknownReplicaSpace", { spaceId: Schema.String }) {}

export class UnknownOperation extends Schema.TaggedError<
  UnknownOperation,
  { readonly brand: unique symbol }
>()("UnknownReplicaOperation", {
  spaceId: Schema.String,
  operation: Schema.String,
}) {}

type SpaceId = EventLogMessage.StoreId
type NativeMutation = Mutation.Any & {
  readonly eventGroup: EventGroup.AnyWithProps
  readonly nativeLayer: Layer.Layer<never, unknown, unknown>
  readonly clientNativeLayer: Layer.Layer<never, unknown, unknown>
}

type ClientSpace = {
  readonly changes: Stream.Stream<void>
  readonly query: <Q extends Query.Any>(
    operation: Q,
    payload: Q["payloadSchema"]["Type"],
  ) => Effect.Effect<
    Q["successSchema"]["Type"],
    Q["errorSchema"]["Type"] | UnknownOperation
  >
  readonly mutate: <M extends Mutation.Any>(
    operation: M,
    payload: Mutation.Payload<M>,
  ) => Effect.Effect<
    Mutation.Success<M>,
    Mutation.Rejection<M> | EventJournal.EventJournalError | UnknownOperation
  >
}

type ReplicaService = {
  readonly query: ClientSpace["query"]
  readonly space: (spaceId: SpaceId) => Effect.Effect<ClientSpace, UnknownSpace>
}

export class Service extends Context.Service<Service, ReplicaService>()(
  "BrowserReplica/Service",
) {}

type ClientOptions<
  M extends NativeMutation,
  Q extends Query.Any,
  ER,
  RR,
  HS,
  HE,
  HR,
> = {
  readonly name: string
  readonly definition: {
    readonly mutations: ReadonlyArray<M>
    readonly queries: ReadonlyArray<Q>
  }
  readonly handlers: Layer.Layer<HS, HE, HR>
  readonly changes: Effect.Effect<Stream.Stream<void>, ER, RR>
  /**
   * Journal entries replayed into this replica's in-memory handlers. Defaults
   * to all; a persistent vertical whose rows come from the durable account
   * projection replays nothing or only its volatile event tags.
   */
  readonly replay?: Replica.ReplaySelection
}

const makeClient = <
  M extends NativeMutation,
  Q extends Query.Any,
  ER,
  RR,
  HS,
  HE,
  HR,
  LS,
  LE,
  LR,
>(
  options: ClientOptions<M, Q, ER, RR, HS, HE, HR>,
  locals: Layer.Layer<LS, LE, LR>,
) =>
  Effect.gen(function* () {
    const owner = yield* BoundOwner
    const scope = yield* Scope.Scope
    const localsScope = yield* Scope.fork(scope)
    type Writer = Mutation.ClientWriter["Service"]["write"]
    const ready = yield* Deferred.make<Writer, Mutation.ClientUnavailable>()
    const failWriter = Deferred.fail(ready, new Mutation.ClientUnavailable())
    const guardWriter = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(
        Effect.onExit((exit) =>
          Exit.isFailure(exit) ? Effect.asVoid(failWriter) : Effect.void,
        ),
      )
    const closed = yield* Ref.make(false)
    const writerLayer = Layer.succeed(Mutation.ClientWriter, {
      write: (...args) =>
        Effect.flatMap(Deferred.await(ready), (write) =>
          Effect.flatMap(Ref.get(closed), (isClosed) =>
            isClosed
              ? Effect.fail(new Mutation.ClientUnavailable())
              : write(...args),
          ),
        ),
    })
    yield* Effect.addFinalizer(() =>
      Ref.set(closed, true).pipe(Effect.andThen(failWriter), Effect.asVoid),
    )
    const localsContext = yield* Layer.buildWithScope(
      Layer.fresh(locals).pipe(Layer.provide(writerLayer)),
      localsScope,
    ).pipe(guardWriter)
    const privateLocals = Context.merge(
      Context.make(Mutation.ClientLifecycle, {
        afterApply: () => Effect.void,
        afterWrite: () => Effect.void,
      }),
      localsContext,
    )
    const handlersContext = yield* Layer.buildWithScope(
      Layer.fresh(options.handlers).pipe(
        Layer.provideMerge(Layer.succeedContext(privateLocals)),
      ),
      localsScope,
    ).pipe(guardWriter)
    const externalQueries =
      yield* Effect.context<
        Exclude<Context.Service.Identifier<Q["handler"]>, HS | LS>
      >()
    const domainContext = Context.merge(externalQueries, handlersContext)
    const { definition } = options
    const queries = new Map<Query.Any, unknown>(
      definition.queries.map((operation) => [
        operation,
        Query.resolve(
          operation,
          Context.make(
            operation.handler,
            Context.getUnsafe(domainContext, operation.handler),
          ),
        ),
      ]),
    )
    const changes = yield* options.changes.pipe(
      Effect.provideContext(domainContext),
    )
    const native = yield* Replica.openLog(
      owner.config,
      Definition.eventLogSchema(definition),
      (runtime) =>
        Definition.clientEventLogHandlers(definition).pipe(
          Layer.provide(Layer.succeedContext(domainContext)),
          Layer.provide(
            Mutation.clientExecutionLayer(
              runtime.handle,
              Context.get(domainContext, Mutation.ClientLifecycle),
            ),
          ),
        ),
      owner.account.userId,
      owner.account.platform,
      owner.account.options,
      options.replay,
    ).pipe(
      guardWriter,
      Effect.map((native) => ({
        ...native,
        context: publicContext(native.context),
      })),
      Effect.withSpan("BrowserReplica.open", {
        attributes: { replica: options.name },
      }),
    )
    yield* Scope.addFinalizerExit(scope, (exit) =>
      Scope.close(localsScope, exit),
    )
    const query = <D extends Query.Any>(
      operation: D,
      payload: D["payloadSchema"]["Type"],
    ): Effect.Effect<
      D["successSchema"]["Type"],
      D["errorSchema"]["Type"] | UnknownOperation
    > => {
      const execute = queries.get(operation)
      if (execute === undefined)
        return Effect.fail(
          new UnknownOperation({
            spaceId: native.storeId,
            operation: operation.name,
          }),
        )
      const invoke = execute as (input: {
        readonly payload: D["payloadSchema"]["Type"]
      }) => Effect.Effect<D["successSchema"]["Type"], D["errorSchema"]["Type"]>
      return invoke({ payload })
    }
    const mutate = <D extends Mutation.Any>(
      operation: D,
      payload: Mutation.Payload<D>,
    ): Effect.Effect<
      Mutation.Success<D>,
      Mutation.Rejection<D> | EventJournal.EventJournalError | UnknownOperation
    > => {
      if (
        !definition.mutations.some(
          (declared: Mutation.Any) => declared === operation,
        )
      )
        return Effect.fail(
          new UnknownOperation({
            spaceId: native.storeId,
            operation: operation.name,
          }),
        )
      const item = { event: operation.name, payload } as Parameters<
        typeof native.client
      >[0]
      // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion
      return (
        native.client(item) as Effect.Effect<
          Mutation.Success<D>,
          Mutation.Rejection<D> | EventJournal.EventJournalError
        >
      ).pipe(
        Effect.tap(() =>
          Context.get(domainContext, Mutation.ClientLifecycle).afterWrite(
            operation.name,
          ),
        ),
      )
    }
    const space: ClientSpace = { changes, query, mutate }
    const writer: Writer = (operation, payload) =>
      mutate(operation, payload).pipe(
        Effect.catchTag("UnknownReplicaOperation", () =>
          Effect.fail(
            new Mutation.ClientMutationNotDeclared({
              operation: operation.name,
            }),
          ),
        ),
      )
    yield* Deferred.succeed(ready, writer)
    const service: ReplicaService = {
      query,
      space: (spaceId) =>
        spaceId === native.storeId
          ? Effect.succeed(space)
          : Effect.fail(new UnknownSpace({ spaceId })),
    }
    return Context.mergeAll(
      native.context,
      Context.omit(
        Mutation.ClientWriter,
        Mutation.ClientLifecycle,
      )(localsContext),
      Context.make(Service, service),
      Context.make(Controls, controls(native)),
    )
  })

const layerWithLocals = <
  E,
  R,
  M extends NativeMutation,
  Q extends Query.Any,
  ER,
  RR,
  HS,
  HE,
  HR,
  LS,
  LE,
  LR,
>(
  layerOwner: Layer.Layer<BoundOwner, E, R>,
  options: ClientOptions<M, Q, ER, RR, HS, HE, HR>,
  locals: Layer.Layer<LS, LE, LR>,
) =>
  Layer.effectContext(makeClient(options, locals)).pipe(
    Layer.provide(layerOwner),
  )

export function layer<
  E,
  R,
  M extends NativeMutation,
  Q extends Query.Any,
  ER,
  RR,
  HS,
  HE,
  HR,
>(
  owner: Layer.Layer<BoundOwner, E, R>,
  options: ClientOptions<M, Q, ER, RR, HS, HE, HR> & {
    readonly locals?: never
  },
): ReturnType<
  typeof layerWithLocals<E, R, M, Q, ER, RR, HS, HE, HR, never, never, never>
>
export function layer<
  E,
  R,
  M extends NativeMutation,
  Q extends Query.Any,
  ER,
  RR,
  HS,
  HE,
  HR,
  LS,
  LE,
  LR,
>(
  owner: Layer.Layer<BoundOwner, E, R>,
  options: ClientOptions<M, Q, ER, RR, HS, HE, HR> & {
    readonly locals: Layer.Layer<LS, LE, LR>
  },
): ReturnType<
  typeof layerWithLocals<E, R, M, Q, ER, RR, HS, HE, HR, LS, LE, LR>
>
export function layer<
  E,
  R,
  M extends NativeMutation,
  Q extends Query.Any,
  ER,
  RR,
  HS,
  HE,
  HR,
  LS,
  LE,
  LR,
>(
  owner: Layer.Layer<BoundOwner, E, R>,
  options: ClientOptions<M, Q, ER, RR, HS, HE, HR> & {
    readonly locals?: Layer.Layer<LS, LE, LR>
  },
) {
  return options.locals === undefined
    ? layerWithLocals(owner, options, Layer.empty)
    : layerWithLocals(owner, options, options.locals)
}

/**
 * The durable half of a persistent vertical: the typed service key its
 * handlers, queries and locals observe, plus how to build that runtime from the
 * account's projection capability and the bound owner.
 *
 * `persistent` acquires `ProjectionDatabase<Version>` itself, so a missing
 * projection capability is a compile-time requirement instead of a runtime
 * branch and no vertical repeats the owner lookup.
 */
export interface PersistentOptions<
  M extends NativeMutation,
  Q extends Query.Any,
  HS,
  HE,
  HR,
  I,
  Row,
  Version extends IndexedDbVersion.AnyWithProps,
  RE = never,
  R2 = never,
  LE2 = never,
  LR2 = never,
  ER = never,
  RR = never,
> {
  readonly name: string
  readonly definition: {
    readonly mutations: ReadonlyArray<M>
    readonly queries: ReadonlyArray<Q>
  }
  readonly runtime: {
    readonly service: Context.Key<I, ProjectionRuntimeShape<Row>>
    /** Build the runtime; it keeps its own typed error and requirement channels. */
    readonly make: (options: {
      readonly account: string
      readonly owner: AccountProjection<Version>
      readonly platform: ReplicaPlatform
    }) => Effect.Effect<ProjectionRuntimeShape<Row>, RE, R2>
  }
  readonly handlers: Layer.Layer<HS, HE, HR>
  /**
   * Override the journal-first lifecycle. The default is a no-op `afterApply`
   * and an `afterWrite` that awaits the projection runtime's materialization.
   */
  readonly lifecycle?: Layer.Layer<Mutation.ClientLifecycle, LE2, LR2>
  /**
   * Coarse invalidation stream; defaults to the projection runtime's own
   * committed/journal/session stream.
   */
  readonly changes?: Effect.Effect<Stream.Stream<void>, ER, RR>
  /** Journal entries replayed into memory. Persistent verticals default to none. */
  readonly replay?: Replica.ReplaySelection
}

/**
 * Common composition for a persistent vertical. It builds the durable
 * projection runtime, wires the journal-first `ClientLifecycle` and coarse
 * change stream, and leaves the native replica entrypoint (`layer`) unchanged.
 *
 * `locals` is always explicit (pass `Layer.empty` when a vertical has none);
 * the runtime service and `ClientWriter` are provided to it. The character
 * vertical uses it for its Yjs document and directory cache hook.
 *
 * The caller supplies only what is genuinely vertical-specific: its definition,
 * runtime service, handlers, and locals. `afterApply` never materializes,
 * because it runs before the journal commit; only `afterWrite` may await the
 * projection, and that failure is visible on the next read rather than
 * rejecting the committed mutation.
 */
export const persistent = <
  E,
  R,
  M extends NativeMutation,
  Q extends Query.Any,
  HS,
  HE,
  HR,
  I,
  Row,
  Version extends IndexedDbVersion.AnyWithProps,
  RE = never,
  R2 = never,
  LS = never,
  LE = never,
  LR = never,
  LE2 = never,
  LR2 = never,
  ER = never,
  RR = never,
>(
  owner: Layer.Layer<BoundOwner, E, R>,
  options: PersistentOptions<
    M,
    Q,
    HS,
    HE,
    HR,
    I,
    Row,
    Version,
    RE,
    R2,
    LE2,
    LR2,
    ER,
    RR
  > & { readonly locals: Layer.Layer<LS, LE, LR> },
) => {
  const runtimeLayer = Layer.effect(
    options.runtime.service,
    Effect.gen(function* () {
      const bound = yield* BoundOwner
      const owner = yield* ProjectionDatabase<Version>()
      return yield* options.runtime.make({
        account: bound.account.userId,
        owner,
        platform: bound.account.platform,
      })
    }),
  )
  const withRuntime = Layer.flatMap(runtimeLayer, (runtimeContext) => {
    const runtimeServices = Layer.succeedContext(runtimeContext)
    const withLocals = Layer.provideMerge(options.locals, runtimeServices)
    return Layer.flatMap(withLocals, (localsContext) => {
      const localsContextLayer = Layer.succeedContext(localsContext)
      const lifecycle =
        options.lifecycle ??
        Layer.effect(
          Mutation.ClientLifecycle,
          Effect.succeed({
            afterApply: () => Effect.void,
            // The journal commit already succeeded. Awaiting materialization
            // must never fail the mutation; storage failure surfaces on the
            // next read and through the runtime's change stream.
            afterWrite: () =>
              Context.get(runtimeContext, options.runtime.service).afterWrite,
          }),
        )
      return Layer.merge(
        localsContextLayer,
        lifecycle.pipe(Layer.provide(localsContextLayer)),
      )
    })
  })
  const changes: Effect.Effect<
    Stream.Stream<void>,
    ER,
    RR | I
  > = options.changes ??
  Effect.map(options.runtime.service, (runtime) => runtime.changes)
  return layer(owner, {
    name: options.name,
    definition: options.definition,
    handlers: options.handlers,
    locals: withRuntime,
    changes,
    // Structured rows are derived from the durable journal; a cold start must
    // not replay them into memory. Volatile tags stay an explicit override.
    replay: options.replay ?? replayNothing,
  })
}
