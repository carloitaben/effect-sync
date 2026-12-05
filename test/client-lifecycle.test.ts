import { describe, expect, expectTypeOf, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { Event, EventJournal, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { BookmarkCompaction } from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Definition from "../src/replication/Definition.ts"
import * as Mutation from "../src/replication/Mutation.ts"
import * as Query from "../src/replication/Query.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../src/replication/ReplicaPlatform.ts"
import { testReplicaLease } from "./replicaLease.ts"

class LocalConfig extends Context.Service<LocalConfig, string>()(
  "ClientLifecycleTest/LocalConfig",
) {}
class ExternalConfig extends Context.Service<ExternalConfig, string>()(
  "ClientLifecycleTest/ExternalConfig",
) {}
class ProbeError extends Schema.TaggedError<
  ProbeError,
  { readonly brand: unique symbol }
>()("ProbeError", {}) {}

const ChangedEvent = Event.make({
  tag: "Changed.v1",
  primaryKey: () => "one",
  payload: Schema.String,
  success: Schema.String,
  error: ProbeError,
})
const Changed = Mutation.make(ChangedEvent.tag, {
  version: 1,
  event: ChangedEvent,
})
const RejectedEvent = Event.make({
  tag: "Rejected.v1",
  primaryKey: () => "one",
  payload: Schema.String,
  success: Schema.String,
  error: ProbeError,
})
const Rejected = Mutation.make(RejectedEvent.tag, {
  version: 1,
  event: RejectedEvent,
})
const ReadValue = Query.make("ReadValue", { success: Schema.String })
const definition = Definition.make({
  version: 1,
  models: [],
  mutations: [Changed, Rejected],
  queries: [ReadValue],
})

const checkLocalRequirements = (
  ownerLayer: Layer.Layer<BrowserReplica.BoundOwner>,
) => {
  const handlers = Layer.mergeAll(
    Changed.toLayer(
      Effect.map(
        LocalConfig,
        (local) =>
          ({ payload }) =>
            Effect.succeed(`${local}:${payload}`),
      ),
    ),
    Rejected.toLayer(() => Effect.fail(new ProbeError())),
    ReadValue.toLayer(
      Effect.map(LocalConfig, (local) => () => Effect.succeed(local)),
    ),
  )
  const options = {
    name: "types",
    definition,
    handlers,
    changes: Effect.succeed(Stream.empty),
  }
  const withoutLocals = BrowserReplica.layer(ownerLayer, options)
  expectTypeOf<
    Layer.Services<typeof withoutLocals>
  >().toEqualTypeOf<LocalConfig>()

  const locals = Layer.effect(LocalConfig, ExternalConfig)
  const withLocals = BrowserReplica.layer(ownerLayer, { ...options, locals })
  expectTypeOf<
    Layer.Services<typeof withLocals>
  >().toEqualTypeOf<ExternalConfig>()
  expectTypeOf<
    Extract<Layer.Success<typeof withLocals>, LocalConfig>
  >().toEqualTypeOf<LocalConfig>()

  const missingQuery = BrowserReplica.layer(ownerLayer, {
    ...options,
    handlers: Layer.merge(
      Changed.toLayer(({ payload }) => Effect.succeed(payload)),
      Rejected.toLayer(() => Effect.fail(new ProbeError())),
    ),
  })
  expectTypeOf<
    Extract<
      Layer.Services<typeof missingQuery>,
      Context.Service.Identifier<typeof ReadValue.handler>
    >
  >().toEqualTypeOf<Context.Service.Identifier<typeof ReadValue.handler>>()
  // @ts-expect-error The declared query requires its handler layer.
  void Effect.runPromise(Effect.scoped(Layer.build(missingQuery)))
}
void checkLocalRequirements

const owner = Effect.map(EventJournal.makeMemory, (journal) => {
  const platform: ReplicaPlatform = {
    resolveAddress: replicaAddressForDatabase,
    acquireReplicaLease: (database) =>
      Effect.succeed(testReplicaLease(database)),
    journal: () => Layer.succeed(EventJournal.EventJournal, journal),
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    registerIdentity: () => Effect.void,
    withIdentityLock: (_id, effect) => effect,
    persistent: KeyValueStore.layerMemory,
    session: KeyValueStore.layerMemory,
    recoveryHints: Stream.empty,
  }
  return BrowserReplica.Owner.of({ userId: "alice", platform })
})

describe("browser client lifecycle", () => {
  it.effect(
    "shares resource locals with handlers and queries, then runs lifecycle hooks",
    () =>
      Effect.gen(function* () {
        const ownerService = yield* owner
        const ownerLayer = Layer.succeed(BrowserReplica.Owner, ownerService)
        const lifecycle: Array<string> = []
        const earlyWrite = yield* Deferred.make<"Success" | "Failure">()
        const capturedWriter =
          yield* Deferred.make<Mutation.ClientWriter["Service"]["write"]>()
        const locals = Layer.merge(
          Layer.effect(
            LocalConfig,
            Effect.gen(function* () {
              const writer = yield* Mutation.ClientWriter
              yield* Deferred.succeed(capturedWriter, writer.write)
              yield* Effect.forkScoped(
                writer.write(Changed, "captured").pipe(
                  Effect.exit,
                  Effect.flatMap((exit) =>
                    Deferred.succeed(earlyWrite, exit._tag),
                  ),
                ),
              )
              return "same-local"
            }),
          ),
          Mutation.clientLifecycleLayer({
            afterApply: (name) =>
              Effect.sync(() => lifecycle.push(`apply:${name}`)),
            afterWrite: (name) =>
              Effect.sync(() => lifecycle.push(`write:${name}`)),
          }),
        )
        const handlers = Layer.merge(
          Layer.merge(
            Changed.toLayer(
              Effect.map(
                LocalConfig,
                (local) =>
                  ({ payload }) =>
                    Effect.sync(() => `${local}:${payload}`),
              ),
            ),
            Rejected.toLayer((_input) => Effect.fail(new ProbeError())),
          ),
          ReadValue.toLayer(
            Effect.map(LocalConfig, (local) => () => Effect.succeed(local)),
          ),
        )
        const client = BrowserReplica.layer(
          BrowserReplica.bindOwner(ownerLayer, (userId) => ({
            resource: BookmarksDescriptor.resource,
            resourceKey: userId,
            identityStorageKey: `client-lifecycle:${userId}`,
            compaction: BookmarkCompaction,
            syncPolicy: { _tag: "AlwaysOnline" },
          })),
          {
            name: "client-lifecycle",
            definition,
            locals,
            handlers,
            changes: Effect.succeed(Stream.make(undefined)),
          },
        )
        const scope = yield* Scope.make()
        const context = yield* Layer.buildWithScope(client, scope)
        const service = Context.get(context, BrowserReplica.Service)
        expect(Context.get(context, LocalConfig)).toBe("same-local")
        const replica = yield* service.space(
          Context.get(context, BrowserReplica.Controls).storeId,
        )
        const value = yield* replica.query(ReadValue, undefined)
        const earlyWriteResult = yield* Deferred.await(earlyWrite)
        const changed = yield* replica.mutate(Changed, "value")
        const rejected = yield* replica
          .mutate(Rejected, "value")
          .pipe(Effect.exit)
        expect(value).toBe("same-local")
        expect(earlyWriteResult).toBe("Success")
        expect(changed).toBe("same-local:value")
        expect(rejected._tag).toBe("Failure")
        expect(lifecycle).toEqual([
          "apply:Changed.v1",
          "write:Changed.v1",
          "apply:Changed.v1",
          "write:Changed.v1",
        ])
        yield* Scope.close(scope, Exit.void)
        const writer = yield* Deferred.await(capturedWriter)
        const afterClose = yield* writer(Changed, "closed").pipe(Effect.exit)
        expect(Exit.isFailure(afterClose)).toBe(true)
        if (Exit.isFailure(afterClose)) {
          expect(String(afterClose.cause)).toContain("ClientWriterUnavailable")
        }
      }),
  )

  it.effect("fails captured writers when resource acquisition fails", () =>
    Effect.gen(function* () {
      const captured =
        yield* Deferred.make<Mutation.ClientWriter["Service"]["write"]>()
      const locals = Layer.effect(
        LocalConfig,
        Effect.gen(function* () {
          const writer = yield* Mutation.ClientWriter
          yield* Deferred.succeed(captured, writer.write)
          return "built"
        }),
      )
      const ownerService = yield* owner
      const ownerLayer = Layer.succeed(BrowserReplica.Owner, ownerService)
      const failedHandlers = Layer.merge(
        Layer.effectDiscard(Effect.fail(new ProbeError())),
        ReadValue.toLayer(() => Effect.succeed("value")),
      )
      const client = BrowserReplica.layer(
        BrowserReplica.bindOwner(ownerLayer, (userId) => ({
          resource: BookmarksDescriptor.resource,
          resourceKey: userId,
          identityStorageKey: `client-lifecycle:${userId}`,
          compaction: BookmarkCompaction,
          syncPolicy: { _tag: "AlwaysOnline" },
        })),
        {
          name: "client-lifecycle-failure",
          definition,
          locals,
          handlers: failedHandlers,
          changes: Effect.succeed(Stream.make(undefined)),
        },
      )
      const scope = yield* Scope.make()
      const built = yield* Layer.buildWithScope(client, scope).pipe(Effect.exit)
      expect(built._tag).toBe("Failure")
      const writer = yield* Deferred.await(captured)
      const result = yield* writer(Changed, "value").pipe(Effect.exit)
      expect(result._tag).toBe("Failure")
      yield* Scope.close(scope, Exit.void)
    }),
  )

  it.effect("runs apply hooks for cold replay but not write hooks", () =>
    Effect.gen(function* () {
      const ownerService = yield* owner
      const events: Array<string> = []
      const client = BrowserReplica.layer(
        BrowserReplica.bindOwner(
          Layer.succeed(BrowserReplica.Owner, ownerService),
          (userId) => ({
            resource: BookmarksDescriptor.resource,
            resourceKey: userId,
            identityStorageKey: `client-lifecycle-replay:${userId}`,
            compaction: BookmarkCompaction,
            syncPolicy: { _tag: "AlwaysOnline" },
          }),
        ),
        {
          name: "client-lifecycle-replay",
          definition,
          locals: Mutation.clientLifecycleLayer({
            afterApply: (name) =>
              Effect.sync(() => {
                events.push(`apply:${name}`)
              }),
            afterWrite: (name) =>
              Effect.sync(() => {
                events.push(`write:${name}`)
              }),
          }),
          handlers: Layer.mergeAll(
            Changed.toLayer(({ payload }) => Effect.succeed(payload)),
            Rejected.toLayer(() => Effect.fail(new ProbeError())),
            ReadValue.toLayer(() => Effect.succeed("value")),
          ),
          changes: Effect.succeed(Stream.empty),
        },
      )
      const firstScope = yield* Scope.make()
      const first = yield* Layer.buildWithScope(client, firstScope)
      const firstSpace = yield* Context.get(
        first,
        BrowserReplica.Service,
      ).space(Context.get(first, BrowserReplica.Controls).storeId)
      yield* firstSpace.mutate(Changed, "persisted")
      yield* Scope.close(firstScope, Exit.void)
      events.length = 0

      const secondScope = yield* Scope.make()
      yield* Layer.buildWithScope(client, secondScope)
      expect(events).toEqual(["apply:Changed.v1"])
      yield* Scope.close(secondScope, Exit.void)
    }),
  )
})
