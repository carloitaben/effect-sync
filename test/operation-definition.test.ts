import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import {
  Event,
  EventJournal,
  EventLog,
  EventLogEncryption,
  EventLogMessage,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import { Reactivity } from "effect/reactivity"
import * as Schema from "effect/Schema"
import * as SchemaGetter from "effect/SchemaGetter"
import { expectTypeOf } from "vitest"
import { BookmarksDefinition } from "../src/bookmarks/Bookmarks.ts"
import * as Definition from "../src/replication/Definition.ts"
import * as Mutation from "../src/replication/Mutation.ts"
import * as Query from "../src/replication/Query.ts"

class DecodePrefix extends Context.Service<DecodePrefix, string>()(
  "OperationDefinitionTest/DecodePrefix",
) {}
class EncodePrefix extends Context.Service<EncodePrefix, string>()(
  "OperationDefinitionTest/EncodePrefix",
) {}
class Builder extends Context.Service<Builder, string>()(
  "OperationDefinitionTest/Builder",
) {}
class Invocation extends Context.Service<Invocation, string>()(
  "OperationDefinitionTest/Invocation",
) {}
class Rejected extends Schema.TaggedError<
  Rejected,
  { readonly brand: unique symbol }
>()("Rejected", {}) {}
class BuildFailed extends Schema.TaggedError<
  BuildFailed,
  { readonly brand: unique symbol }
>()("BuildFailed", {}) {}

const Payload = Schema.String.pipe(
  Schema.decodeTo(Schema.String, {
    decode: SchemaGetter.transformEffect((input) =>
      Effect.map(DecodePrefix, (prefix) => `${prefix}${input}`),
    ),
    encode: SchemaGetter.passthrough(),
  }),
)
const NativeEvent = Event.make({
  tag: "TestMutation.v1",
  primaryKey: () => "key",
  payload: Payload,
  success: Schema.Finite,
  error: Rejected,
})
const Write = Mutation.make(NativeEvent.tag, { version: 1, event: NativeEvent })
const OtherEvent = Event.make({ tag: "Other.v1", primaryKey: () => "key" })
const Other = Mutation.make(OtherEvent.tag, { version: 1, event: OtherEvent })
const Read = Query.make("TestQuery", {
  payload: Schema.Finite,
  success: Schema.String,
  error: Rejected,
})
const Operations = Definition.make({
  version: 1,
  models: [],
  mutations: [Write, Other],
  queries: [Read],
})
const nativeHandlers = Definition.eventLogHandlers(Operations)
const writeLayer = Write.toLayer(({ payload }) =>
  payload === "reject"
    ? Effect.fail(new Rejected())
    : Effect.succeed(payload.length),
)
const otherLayer = Other.toLayer(() => Effect.void)

const queryLayer = (onRelease: (scope: "build" | "call") => void) =>
  Read.toLayer(
    Effect.gen(function* () {
      const config = yield* Builder
      if (config === "") return yield* new BuildFailed()
      yield* Effect.addFinalizer(() => Effect.sync(() => onRelease("build")))
      return Effect.fn(function* ({ payload }) {
        const suffix = yield* Invocation
        yield* Effect.addFinalizer(() => Effect.sync(() => onRelease("call")))
        if (payload < 0) return yield* new Rejected()
        return `${config}${payload}${suffix}`
      })
    }),
  )

const missingRequirements = () => {
  const missingDecoder = nativeHandlers.pipe(
    Layer.provide(Layer.merge(writeLayer, otherLayer)),
    Layer.provide(EventLog.layerRegistry),
  )
  // @ts-expect-error The native replay decoder requires DecodePrefix.
  void Effect.runPromise(Effect.scoped(Layer.build(missingDecoder)))
  const missingBuilder = queryLayer(() => {}).pipe(
    Layer.provide(Layer.succeed(Invocation, "invocation")),
  )
  // @ts-expect-error A call dependency does not satisfy a builder dependency.
  void Effect.runPromise(Effect.scoped(Layer.build(missingBuilder)))
  // @ts-expect-error Query handlers must implement the declared success type.
  Read.toLayer(() => Effect.succeed(1))
  // @ts-expect-error Resolution requires the query's handler service.
  Query.resolve(Read, Context.empty())
  // @ts-expect-error Mutation handlers cannot return undeclared rejections.
  Write.toLayer(() => Effect.fail(new BuildFailed()))
  // @ts-expect-error Mutation names must match the native event tags.
  Mutation.make("WrongTag", { version: 1, event: NativeEvent })
  const eventWithEncoder = Event.make({
    tag: "EncodeMutation.v1",
    primaryKey: () => "key",
    payload: Schema.String.pipe(
      Schema.decodeTo(Schema.String, {
        decode: SchemaGetter.passthrough(),
        encode: SchemaGetter.transformEffect((input) =>
          Effect.map(EncodePrefix, (prefix) => `${prefix}${input}`),
        ),
      }),
    ),
  })
  // @ts-expect-error Native writes require a payload schema with no encoding services.
  Mutation.make(eventWithEncoder.tag, { version: 1, event: eventWithEncoder })
}
void missingRequirements

describe("operation definitions", () => {
  it("preserves literal schemas and exact layer channels", () => {
    expectTypeOf(Operations.version).toEqualTypeOf<1>()
    expectTypeOf(Operations.mutations).toEqualTypeOf<
      readonly [typeof Write, typeof Other]
    >()
    expectTypeOf(Operations.queries).toEqualTypeOf<readonly [typeof Read]>()
    expectTypeOf(Write.name).toEqualTypeOf<"TestMutation.v1">()
    expectTypeOf<
      (typeof Write.handler.Identifier)["key"]
    >().toEqualTypeOf<"Replication/Mutation/TestMutation.v1">()
    expectTypeOf<
      (typeof Read.handler.Identifier)["key"]
    >().toEqualTypeOf<"Replication/Query/TestQuery">()
    expectTypeOf<Mutation.Payload<typeof Write>>().toEqualTypeOf<string>()
    expectTypeOf<Mutation.Success<typeof Write>>().toEqualTypeOf<number>()
    expectTypeOf<Mutation.Rejection<typeof Write>>().toEqualTypeOf<Rejected>()
    type QueryLayer = ReturnType<typeof queryLayer>
    expectTypeOf<Layer.Services<QueryLayer>>().toEqualTypeOf<
      Builder | Invocation
    >()
    expectTypeOf<Layer.Error<QueryLayer>>().toEqualTypeOf<BuildFailed>()
    expectTypeOf<Layer.Services<typeof nativeHandlers>>().toEqualTypeOf<
      | typeof Write.handler.Identifier
      | typeof Other.handler.Identifier
      | EventLog.Registry
      | DecodePrefix
    >()
    type QueryExecute = ReturnType<typeof Read.handler.Service.resolve>
    expectTypeOf<
      Parameters<QueryExecute>[0]["payload"]
    >().toEqualTypeOf<number>()
    expectTypeOf<ReturnType<QueryExecute>>().toEqualTypeOf<
      Effect.Effect<string, Rejected>
    >()
  })

  it("rejects duplicate names in each declaration inventory", () => {
    const [model] = BookmarksDefinition.models
    expect(() =>
      Definition.make({ version: 1, models: [model, model], mutations: [] }),
    ).toThrow("Duplicate model name: Bookmark")
    expect(() =>
      Definition.make({ version: 1, models: [], mutations: [Write, Write] }),
    ).toThrow("Duplicate mutation name: TestMutation.v1")
    expect(() =>
      Definition.make({
        version: 1,
        models: [],
        mutations: [],
        queries: [Read, Read],
      }),
    ).toThrow("Duplicate query name: TestQuery")
  })

  it("fails registration, not the first write, when a mutation handler is missing", async () => {
    const missingMutation = nativeHandlers.pipe(
      Layer.provide(writeLayer),
      Layer.provide(EventLog.layerRegistry),
      Layer.provide(Layer.succeed(DecodePrefix, "decoded:")),
    )
    const exit = await Effect.runPromiseExit(
      // @ts-expect-error Deliberately omit Other's required handler to test untyped wiring.
      Effect.scoped(Layer.build(missingMutation)),
    )
    expect(exit._tag).toBe("Failure")
    if (exit._tag === "Failure")
      expect(Cause.pretty(exit.cause)).toContain(
        `Service not found: ${Other.handler.key}`,
      )
  })

  it.effect(
    "rejects incompatible same-name query providers before executing",
    () =>
      Effect.gen(function* () {
        const read = Query.make("Collision", {
          payload: Schema.String,
          success: Schema.String,
          error: Rejected,
        })
        let calls = 0
        const track = <A>(value: A) =>
          Effect.sync(() => {
            calls++
            return value
          })
        const expected = read.toLayer(({ payload }) =>
          track(payload.toUpperCase()),
        )
        const numberPayload = Query.make(read.name, {
          payload: Schema.Finite,
          success: Schema.String,
          error: Rejected,
        })
        const numberSuccess = Query.make(read.name, {
          payload: Schema.String,
          success: Schema.Finite,
          error: Rejected,
        })
        const differentError = Query.make(read.name, {
          payload: Schema.String,
          success: Schema.String,
          error: BuildFailed,
        })
        for (const [part, provider] of [
          [
            "payload",
            numberPayload.toLayer(({ payload }) => track(`text${payload + 1}`)),
          ],
          [
            "success",
            numberSuccess.toLayer(({ payload }) => track(payload.length)),
          ],
          ["error", differentError.toLayer(({ payload }) => track(payload))],
        ] as const) {
          const context = yield* Layer.build(Layer.mergeAll(expected, provider))
          expect(() => Query.resolve(read, context)).toThrow(
            `Incompatible handler contract for ${read.handler.key}: ${part} schema differs`,
          )
        }
        expect(calls).toBe(0)
      }),
  )

  it.effect(
    "rejects incompatible same-name mutation providers at native registration",
    () =>
      Effect.gen(function* () {
        const event = Event.make({
          tag: Write.name,
          primaryKey: () => "key",
          payload: Schema.Finite,
          success: Schema.String,
        })
        const otherWrite = Mutation.make(event.tag, { version: 1, event })
        let calls = 0
        const conflictingLayer = otherWrite.toLayer(({ payload }) =>
          Effect.sync(() => {
            calls++
            return `text${payload + 1}`
          }),
        )
        const definition = Definition.make({
          version: 1,
          models: [],
          mutations: [Write],
        })
        const journal = yield* EventJournal.makeMemory
        const identity = yield* EventLog.makeIdentity.pipe(
          Effect.provide(EventLogEncryption.layerSubtle),
        )
        const result = yield* Layer.build(
          EventLog.layer(
            Definition.eventLogSchema(definition),
            Definition.eventLogHandlers(definition),
          ).pipe(
            Layer.provide(Layer.merge(writeLayer, conflictingLayer)),
            Layer.provide(Layer.succeed(DecodePrefix, "decoded:")),
            Layer.provide(Layer.succeed(EventLog.Identity, identity)),
            Layer.provide(Layer.succeed(EventJournal.EventJournal, journal)),
            Layer.provide(
              Layer.succeed(
                EventLog.CurrentStoreId,
                EventLogMessage.StoreId.make("operation-definition:collision"),
              ),
            ),
          ),
        ).pipe(Effect.exit)
        expect(result._tag).toBe("Failure")
        if (result._tag === "Failure")
          expect(Cause.pretty(result.cause)).toContain(
            `Incompatible handler contract for ${Write.handler.key}: payload schema differs`,
          )
        const entries = yield* journal.entries
        expect(entries).toHaveLength(0)
        expect(calls).toBe(0)
      }),
  )

  it.effect(
    "captures builder and call dependencies without keeping the call scope open",
    () => {
      const scopes: Array<string> = []
      const layer = queryLayer((scope) => {
        scopes.push(scope)
      })
      return Effect.gen(function* () {
        const failedBuild = yield* Layer.build(layer).pipe(
          Effect.provideService(Builder, ""),
          Effect.flip,
        )
        expect(failedBuild).toBeInstanceOf(BuildFailed)
        yield* Effect.scoped(
          Effect.gen(function* () {
            const context = yield* Layer.build(layer)
            const execute = Query.resolve(Read, context)
            expectTypeOf(execute).toEqualTypeOf<
              (input: {
                readonly payload: number
              }) => Effect.Effect<string, Rejected>
            >()
            const value = yield* execute({ payload: 1 })
            expect(value).toBe("build:1:call")
            expect(scopes).toEqual(["call"])
            const failure = yield* execute({ payload: -1 }).pipe(Effect.flip)
            expect(failure).toBeInstanceOf(Rejected)
            expect(scopes).toEqual(["call", "call"])
          }),
        )
        expect(scopes).toEqual(["call", "call", "build"])
      }).pipe(
        Effect.provideService(Builder, "build:"),
        Effect.provideService(Invocation, ":call"),
      )
    },
  )

  it.effect(
    "uses stable namespaced handler keys and preserves native replay and journal rejection",
    () =>
      Effect.gen(function* () {
        const sameEvent = Event.make({
          tag: NativeEvent.tag,
          primaryKey: NativeEvent.primaryKey,
          payload: Payload,
          success: Schema.Finite,
          error: Rejected,
        })
        const sameWrite = Mutation.make(NativeEvent.tag, {
          version: 1,
          event: sameEvent,
        })
        const queryOptions = {
          payload: Payload,
          success: Schema.Finite,
          error: Rejected,
        }
        const read = Query.make(Write.name, queryOptions)
        const sameRead = Query.make(Write.name, queryOptions)
        const definition = Definition.make({
          version: 1,
          models: [],
          mutations: [Write, Other],
          queries: [read],
        })
        expect(sameWrite.handler).not.toBe(Write.handler)
        expect(sameRead.handler).not.toBe(read.handler)
        expect(read.handler.key).not.toBe(Write.handler.key)
        const schema = Definition.eventLogSchema(definition)
        const handlers = Definition.eventLogHandlers(definition)
        const journal = yield* EventJournal.makeMemory
        const identity = yield* EventLog.makeIdentity.pipe(
          Effect.provide(EventLogEncryption.layerSubtle),
        )
        const storeId = EventLogMessage.StoreId.make(
          "operation-definition:test",
        )
        const seen: Array<Mutation.EventInput<string>> = []
        const trackedWriteLayer = sameWrite.toLayer((input) =>
          Effect.sync(() => seen.push(input)).pipe(
            Effect.andThen(
              input.payload === "reject"
                ? Effect.fail(new Rejected())
                : Effect.succeed(input.payload.length),
            ),
          ),
        )
        const readLayer = sameRead.toLayer(({ payload }) =>
          Effect.succeed(payload.length + 100),
        )
        const context = yield* Layer.build(
          EventLog.layer(schema, handlers).pipe(
            Layer.provideMerge(
              Layer.mergeAll(trackedWriteLayer, otherLayer, readLayer),
            ),
            Layer.provide(Layer.succeed(DecodePrefix, "decoded:")),
            Layer.provide(Layer.succeed(EventLog.Identity, identity)),
            Layer.provide(Layer.succeed(EventJournal.EventJournal, journal)),
            Layer.provide(Layer.succeed(EventLog.CurrentStoreId, storeId)),
          ),
        )
        const readResult = yield* Query.resolve(
          read,
          context,
        )({
          payload: "old",
        })
        expect(readResult).toBe(103)
        const client = yield* EventLog.makeClient(schema).pipe(
          Effect.provideContext(context),
        )
        const first = yield* client({ event: Write.name, payload: "old" })
        const second = yield* client({ event: Write.name, payload: "new" })
        const failure = yield* client({
          event: Write.name,
          payload: "reject",
        }).pipe(Effect.flip)
        expect([first, second]).toEqual([3, 3])
        expect(failure).toBeInstanceOf(Rejected)
        const entries = yield* journal.entries
        expect(entries).toHaveLength(2)
        const [old, newer] = entries
        if (old === undefined || newer === undefined)
          return yield* Effect.die("Expected two accepted writes")
        const registry = Context.get(context, EventLog.Registry)
        const replay = EventLog.makeReplayFromRemote({
          handlers: registry.handlers,
          storeId,
          identity,
          reactivity: yield* Reactivity.make,
          reactivityKeys: registry.reactivityKeys,
          logAnnotations: {
            service: "OperationDefinitionTest",
            effect: "replay",
          },
        })
        // Intentionally don't supply the decoder to replay: registration captures it.
        // The native registry erases dynamic handler errors.
        // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
        yield* replay({ entry: old, conflicts: [newer] }).pipe(Effect.orDie)
        expect(seen.at(-1)).toEqual({
          entry: old,
          storeId,
          payload: "decoded:old",
          conflicts: [{ entry: newer, payload: "decoded:new" }],
        })
      }),
  )
})
