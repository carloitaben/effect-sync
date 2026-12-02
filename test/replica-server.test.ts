import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventGroup } from "effect/eventlog"
import { EventLogMessage } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as SchemaTransformation from "effect/SchemaTransformation"
import { describe, expect, it } from "vitest"
import { makeReplicaDescriptor } from "../src/replication/ReplicaDescriptor.ts"
import {
  makeReplicaServer,
  makeReplicaServerWithRequirements,
  type ReplicaServerRegistration,
} from "../src/server/ReplicaServer.ts"
import * as Server from "../src/server/Server.ts"

const groupA = EventGroup.empty.add({
  tag: "A.v1",
  primaryKey: () => "a",
  payload: Schema.Uint8Array,
})
const groupB = EventGroup.empty.add({
  tag: "B.v1",
  primaryKey: () => "b",
  payload: Schema.Uint8Array,
})

const registration = <Group extends EventGroup.AnyWithProps>(
  events: Group,
  parse: (value: string) => string | undefined,
  name: string,
): ReplicaServerRegistration<Group> => {
  const descriptor = makeReplicaDescriptor({
    events,
    store: {
      keySchema: Schema.NonEmptyString,
      make: (key) => key as never,
      parse,
      journalDatabase: (key) => key,
    },
  })
  return {
    descriptor,
    validateEntries: (id, values) =>
      Effect.map(
        Effect.forEach(values, (entry) => descriptor.validateEntry(entry, id)),
        (valid) => valid.every(Boolean),
      ),
    exists: (id) => Effect.succeed(id === name),
    authorizeRead: (_key, id) => Effect.succeed(id === name),
    authorizeWrite: (_key, id, entries) =>
      Effect.succeed(
        id === name &&
          entries.every(
            (entry) => entry.event === "A.v1" || entry.event === "B.v1",
          ),
      ),
  }
}

const entries = [{ event: "A.v1", primaryKey: "a", payload: new Uint8Array() }]

describe("ReplicaServer registry", () => {
  it("denies unknown stores and dispatches a uniquely registered store", () => {
    const registry = makeReplicaServer([
      registration(
        groupA,
        (value) => (value === "a:one" ? "one" : undefined),
        "one",
      ),
      registration(
        groupB,
        (value) => (value === "b:two" ? "two" : undefined),
        "two",
      ),
    ])

    expect(registry.resolve("unknown")).toBeUndefined()
    expect(Effect.runSync(registry.exists("unknown"))).toBe(false)
    expect(Effect.runSync(registry.authorizeRead("key", "unknown"))).toBe(false)
    expect(
      Effect.runSync(registry.authorizeWrite("key", "unknown", entries)),
    ).toBe(false)

    expect(registry.resolve("a:one")?.id).toBe("one")
    expect(Effect.runSync(registry.exists("a:one"))).toBe(true)
    expect(Effect.runSync(registry.authorizeRead("key", "a:one"))).toBe(true)
    expect(
      Effect.runSync(registry.authorizeWrite("key", "a:one", entries)),
    ).toBe(false)
    expect(
      Effect.runSync(
        registry.authorizeWrite("key", "a:one", [
          { event: "B.v1", primaryKey: "b", payload: new Uint8Array() },
        ]),
      ),
    ).toBe(false)
    expect(
      Effect.runSync(
        registry.authorizeWrite("key", "a:one", [
          { event: "Missing.v1", primaryKey: "?", payload: new Uint8Array() },
        ]),
      ),
    ).toBe(false)
  })

  it("fails closed for overlapping store parsers across every dispatch operation", () => {
    const registry = makeReplicaServer([
      registration(
        groupA,
        (value) => (value === "shared" ? "first" : undefined),
        "first",
      ),
      registration(
        groupB,
        (value) => (value === "shared" ? "second" : undefined),
        "second",
      ),
    ])

    expect(registry.resolve("shared")).toBeUndefined()
    expect(Effect.runSync(registry.exists("shared"))).toBe(false)
    expect(Effect.runSync(registry.authorizeRead("key", "shared"))).toBe(false)
    expect(
      Effect.runSync(registry.authorizeWrite("key", "shared", entries)),
    ).toBe(false)
  })
})

class DecoderDependency extends Context.Service<DecoderDependency, string>()(
  "ReplicaServer/DecoderDependency",
) {}

const ServicefulString = Schema.String.pipe(
  Schema.decodeTo(
    Schema.String,
    SchemaTransformation.transformEffect({
      decode: (value) => Effect.map(DecoderDependency, () => value),
      encode: Effect.succeed,
    }),
  ),
)
const servicefulEvents = EventGroup.empty.add({
  tag: "Serviceful.v1",
  primaryKey: (payload) => payload,
  payload: ServicefulString,
})
const servicefulDescriptor = makeReplicaDescriptor({
  events: servicefulEvents,
  store: {
    keySchema: Schema.NonEmptyString,
    make: (key) => EventLogMessage.StoreId.make(`serviceful:${key}`),
    parse: (storeId) =>
      storeId.startsWith("serviceful:")
        ? storeId.slice("serviceful:".length)
        : undefined,
    journalDatabase: (key) => `serviceful:${key}`,
  },
})
type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false
type Assert<T extends true> = T
type ServicefulDecoderRequirements =
  ReturnType<typeof servicefulDescriptor.decodeEntry> extends Effect.Effect<
    infer _Value,
    infer _Error,
    infer Requirements
  >
    ? Requirements
    : never
type ServicefulDecoderError =
  ReturnType<typeof servicefulDescriptor.decodeEntry> extends Effect.Effect<
    infer _Value,
    infer Error,
    infer _Requirements
  >
    ? Error
    : never
type ServicefulValidationRequirements =
  ReturnType<typeof servicefulDescriptor.validateEntry> extends Effect.Effect<
    infer _Value,
    infer _Error,
    infer Requirements
  >
    ? Requirements
    : never
export type DecoderPreservesServiceRequirement = Assert<
  Equal<ServicefulDecoderRequirements, DecoderDependency>
>
export type DecoderPreservesSchemaError = Assert<
  Equal<ServicefulDecoderError, Schema.SchemaError>
>
export type ValidationPreservesServiceRequirement = Assert<
  Equal<ServicefulValidationRequirements, DecoderDependency>
>
const servicefulRegistration: ReplicaServerRegistration<
  typeof servicefulEvents,
  DecoderDependency
> = {
  descriptor: servicefulDescriptor,
  validateEntries: (resourceKey, values) =>
    Effect.map(
      Effect.forEach(values, (entry) =>
        servicefulDescriptor.validateEntry(entry, resourceKey),
      ),
      (valid) => valid.every(Boolean),
    ),
  exists: () => Effect.succeed(true),
  authorizeRead: () => Effect.succeed(true),
  authorizeWrite: () => Effect.succeed(true),
}
const servicefulRegistry =
  makeReplicaServerWithRequirements<DecoderDependency>()([
    servicefulRegistration,
  ])
const servicefulEntry = {
  event: "Serviceful.v1",
  primaryKey: "payload",
  payload: Schema.encodeSync(SchemaBinary.toCodec(ServicefulString))("payload"),
}
const servicefulWrite = servicefulRegistry.authorizeWrite(
  "key",
  "serviceful:resource",
  [servicefulEntry],
)
class ServerReady extends Context.Service<ServerReady, boolean>()(
  "ReplicaServer/ServerReady",
) {}
const servicefulServerLayer = Layer.effect(
  ServerReady,
  Effect.as(servicefulWrite, true),
)
// @ts-expect-error The same final startup boundary used by Server.layer requires the decoder service.
Server.provideImplementations(servicefulServerLayer, Layer.empty)

describe("serviceful replica decoder requirements", () => {
  it("starts with its decoder implementation layer and preserves the native key", async () => {
    const implementationLayer = Layer.succeed(
      DecoderDependency,
      "implementation",
    )
    const runningServer = Server.provideImplementations(
      servicefulServerLayer,
      implementationLayer,
    )
    const context = await Effect.runPromise(
      Effect.scoped(Layer.build(runningServer)),
    )
    expect(Context.get(context, ServerReady)).toBe(true)
    await expect(
      Effect.runPromise(
        Effect.provideService(
          servicefulRegistry.authorizeWrite("key", "serviceful:resource", [
            { ...servicefulEntry, primaryKey: "wrong-key" },
          ]),
          DecoderDependency,
          "implementation",
        ),
      ),
    ).resolves.toBe(false)
  })
})
