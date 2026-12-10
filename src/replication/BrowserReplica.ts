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
import * as Definition from "./Definition.ts"
import { replayNothing } from "./JournalReplay.ts"
import * as Mutation from "./Mutation.ts"
import type {
  ProjectionDefinition,
  ProjectionService,
} from "./projection/Projection.ts"
import * as Query from "./Query.ts"
import * as Replica from "./Replica.ts"
import type { ReplicaResource } from "./ReplicaDescriptor.ts"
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

/** The ordinary declarations a persistent feature supplies. */
export interface PersistentOptions<
  Version extends IndexedDbVersion.AnyWithProps,
  Name extends string,
  HS,
  HE,
  HR,
  Row,
  R,
> {
  /** Replica name; also the exact identity key `${name}-eventlog-identity:${userId}`. */
  readonly name: string
  /** Provides the logical journal database and the store ID binding. */
  readonly descriptor: { readonly resource: ReplicaResource }
  /** The feature's settled projection definition. */
  readonly projection: ProjectionDefinition<Version, Name, Row, R>
  readonly handlers: Layer.Layer<HS, HE, HR>
  /** Event compaction installed in the native replica, unchanged. */
  readonly compaction: Layer.Layer<never, never, EventLog.Registry>
}

/** The specialized declarations for a persistent feature with a bound owner. */
export interface PersistentResourceOptions<
  Version extends IndexedDbVersion.AnyWithProps,
  Name extends string,
  HS,
  HE,
  HR,
  Row,
  R,
  ER = never,
  RR = never,
  LS = never,
  LE = never,
  LR = never,
  LE2 = never,
  LR2 = never,
> {
  readonly name: string
  /** The feature's settled projection definition. */
  readonly projection: ProjectionDefinition<Version, Name, Row, R>
  readonly handlers: Layer.Layer<HS, HE, HR>
  /**
   * Feature-local services built before the native replica opens. They may use
   * the projection service; `Mutation.ClientWriter` is provided to them. Pass
   * `Layer.empty` when a feature has none.
   */
  readonly locals: Layer.Layer<LS, LE, LR>
  /** Override the journal-first lifecycle. */
  readonly lifecycle?: Layer.Layer<Mutation.ClientLifecycle, LE2, LR2>
  /** Coarse invalidation stream; defaults to the projection's own stream. */
  readonly changes?: Effect.Effect<Stream.Stream<void>, ER, RR>
  /** Journal entries replayed into memory. Defaults to none. */
  readonly replay?: Replica.ReplaySelection
}

/**
 * Compose a persistent vertical from its settled projection and the bound
 * owner's journal resource. The account owner, store binding, projection
 * service, journal-first lifecycle, and default coarse changes stream are
 * derived from `BoundOwner.config`, so every persistent vertical shares one
 * construction. Specialized verticals supply their explicit locals/lifecycle
 * escape hatches; ordinary verticals delegate here with an account binding.
 *
 * The resulting layer requires the bound owner's own services (the generic
 * `BrowserReplica.Owner` for account bindings), the one checked
 * `ProjectionDatabase` capability, and the feature's own channels; the
 * projection's decoding services (R) pass through untouched.
 *
 * Construction is memoized by the enclosing memo map, which keys layers by
 * identity. A caller that reuses one `boundOwner` value for several accounts
 * must therefore add its own freshness boundary or construct a new owner layer
 * per resource; `persistent` wraps the ordinary account binding in
 * `Layer.fresh` for exactly this reason.
 */
export const persistentResource = <
  E,
  R,
  M extends NativeMutation,
  Q extends Query.Any,
  HS,
  HE,
  HR,
  Version extends IndexedDbVersion.AnyWithProps,
  Name extends string,
  Row,
  R0,
  ER = never,
  RR = never,
  LS = never,
  LE = never,
  LR = never,
  LE2 = never,
  LR2 = never,
>(
  boundOwner: Layer.Layer<BoundOwner, E, R>,
  definition: {
    readonly mutations: ReadonlyArray<M>
    readonly queries: ReadonlyArray<Q>
  },
  options: PersistentResourceOptions<
    Version,
    Name,
    HS,
    HE,
    HR,
    Row,
    R0,
    ER,
    RR,
    LS,
    LE,
    LR,
    LE2,
    LR2
  >,
) => {
  const runtimeLayer = Layer.effect(
    options.projection.service,
    Effect.gen(function* () {
      const bound = yield* BoundOwner
      const database = yield* ProjectionDatabase
      return yield* options.projection.build({
        database,
        platform: bound.account.platform,
        journalDatabase: bound.config.resource.journalDatabase(
          bound.config.resourceKey,
        ),
        storeId: bound.config.resource.make(bound.config.resourceKey),
        binding: {
          parse: bound.config.resource.parse,
          resourceKey: bound.config.resourceKey,
        },
      })
    }),
  )
  const withRuntime = Layer.flatMap(runtimeLayer, (runtimeContext) => {
    const runtimeServices = Layer.succeedContext(runtimeContext)
    const withLocals = Layer.provideMerge(options.locals, runtimeServices)
    return Layer.flatMap(withLocals, (localsContext) => {
      const localsContextLayer = Layer.succeedContext(localsContext)
      const lifecycle: Layer.Layer<
        Mutation.ClientLifecycle,
        LE2,
        LR2 | ProjectionService<Name, Row>
      > =
        options.lifecycle === undefined
          ? Layer.effect(
              Mutation.ClientLifecycle,
              Effect.succeed({
                afterApply: () => Effect.void,
                // The journal commit already succeeded. Awaiting materialization
                // must never fail the mutation; storage failure surfaces on the
                // next read and through the projection's change stream.
                afterWrite: () =>
                  Context.get(runtimeContext, options.projection.service)
                    .afterWrite,
              }),
            )
          : options.lifecycle
      return Layer.merge(
        localsContextLayer,
        lifecycle.pipe(Layer.provide(localsContextLayer)),
      )
    })
  })
  const changes: Effect.Effect<
    Stream.Stream<void>,
    ER,
    RR | ProjectionService<Name, Row>
  > = options.changes === undefined
    ? Effect.map(options.projection.service, (projection) => projection.changes)
    : options.changes
  return layer(boundOwner, {
    name: options.name,
    definition,
    handlers: options.handlers,
    locals: withRuntime,
    changes,
    // Structured rows are derived from the durable journal; a cold start must
    // not replay them into memory. Volatile tags stay an explicit override.
    replay: options.replay ?? replayNothing,
  })
}

/**
 * Compose an ordinary persistent vertical from settled feature declarations.
 * The account resource, store binding, projection service, journal-first
 * lifecycle, and default coarse changes stream are built here, so a vertical
 * supplies only its definition/descriptor/projection/handlers/compaction.
 *
 * The resulting layer requires the generic `BrowserReplica.Owner` and the one
 * checked `ProjectionDatabase` capability; the projection's decoding services
 * (R) and handler/compaction channels pass through untouched. Specialized
 * configuration (controlled identity/sync policy, cold document compaction,
 * custom locals, document-only replay, structured-only `afterWrite`) uses
 * `persistentResource` with an explicit bound owner.
 */
export const persistent = <
  Version extends IndexedDbVersion.AnyWithProps,
  M extends NativeMutation,
  Q extends Query.Any,
  HS,
  HE,
  HR,
  Row,
  R,
  Name extends string = string,
>(
  definition: {
    readonly mutations: ReadonlyArray<M>
    readonly queries: ReadonlyArray<Q>
  },
  options: PersistentOptions<Version, Name, HS, HE, HR, Row, R>,
) => {
  const boundOwner = Layer.effect(
    BoundOwner,
    Effect.map(Owner, (account) =>
      makeBoundOwner(account, {
        resource: options.descriptor.resource,
        resourceKey: account.userId,
        identityStorageKey: `${options.name}-eventlog-identity:${account.userId}`,
        compaction: options.compaction,
        syncPolicy: { _tag: "AlwaysOnline" },
      }),
    ),
  )
  // An ordinary vertical is declared once per feature module, but its bound
  // owner is read from the environment per build. A shared memo map keys
  // layers by identity, so without a freshness boundary the first account's
  // bound owner, projection service, and journal would be served to every
  // later account. `Layer.fresh` builds only this vertical in a new memo map:
  // the feature's own services rebind per build, while the provided `Owner`
  // and `ProjectionDatabase` layers stay memoized by the caller's map, so one
  // owner, socket, and database is still shared per account. Specialized
  // `persistentResource` callers own their explicit bound-owner subgraph and
  // already construct a fresh layer per resource, so they are not wrapped.
  return Layer.fresh(
    persistentResource(boundOwner, definition, {
      name: options.name,
      projection: options.projection,
      handlers: options.handlers,
      locals: Layer.empty,
    }),
  )
}
