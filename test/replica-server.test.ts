import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import {
  EventGroup,
  EventJournal,
  EventLogMessage,
  EventLogServerUnencrypted as Native,
} from "effect/eventlog"
import { HttpRouter } from "effect/http"
import * as Layer from "effect/Layer"
import { RpcSerialization } from "effect/rpc"
import * as Schema from "effect/Schema"
import * as SchemaTransformation from "effect/SchemaTransformation"
import { describe, expect, expectTypeOf, it } from "vitest"
import { SessionRpcMiddleware } from "../src/auth/SessionRpc.ts"
import {
  BookmarkRow,
  BookmarksDefinition,
  WriteBookmark,
} from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import { WriteCharacter } from "../src/character/Character.ts"
import { checkResourceEventContracts } from "../src/replication/ApplicationReplicaContract.ts"
import * as Definition from "../src/replication/Definition.ts"
import * as Mutation from "../src/replication/Mutation.ts"
import * as ReplicaDescriptor from "../src/replication/ReplicaDescriptor.ts"
import * as ServerStore from "../src/replication/ServerStore.ts"
import * as SyncServer from "../src/replication/SyncServer.ts"
import { makeResourcePolicy } from "../src/server/ResourcePolicy.ts"

const rpcDependencies = [
  Layer.succeed(SessionRpcMiddleware, (effect) => effect),
  SyncServer.layerProtocolWebSocket({ path: "/test-sync" }).pipe(
    Layer.provide([HttpRouter.layer, RpcSerialization.layerSchemaBinary()]),
  ),
  Native.layerStoreMappingStatic({
    storeId: EventLogMessage.StoreId.make("test"),
  }),
] as const

describe("public server layer contract", () => {
  const options = {
    definition: {
      ...BookmarksDefinition,
      mutations: [{ ...WriteBookmark, nativeLayer: Layer.empty }],
    },
    authorizeAccess: () => Effect.void,
    authorizeRead: () => Effect.void,
    authorizeMutation: () => Effect.void,
  }

  it.each([
    ["ServerStore", ServerStore.layer(options)],
    [
      "SyncServer",
      SyncServer.layer(options).pipe(Layer.provide([...rpcDependencies])),
    ],
  ] as const)(
    "%s does not start with a declared event but no native handler",
    async (_name, server) => {
      const layer = server.pipe(Layer.provide(Native.layerStorageMemory))
      await expect(
        Effect.runPromise(Effect.scoped(Layer.build(layer))),
      ).rejects.toThrow(
        `Invalid server definition: missing matching native handler for ${WriteBookmark.name}`,
      )
    },
  )
})

type RawNativeMutationOptions = {
  readonly definition: {
    readonly mutations: ReadonlyArray<
      Pick<typeof WriteBookmark, "eventGroup"> & {
        readonly nativeLayer: typeof Layer.empty
      }
    >
  }
  readonly authorizeAccess: () => typeof Effect.void
  readonly authorizeRead: () => typeof Effect.void
  readonly authorizeMutation: () => typeof Effect.void
}
export type ServerStoreRejectsRawNativeMutation = Assert<
  RawNativeMutationOptions extends Parameters<typeof ServerStore.layer>[0]
    ? false
    : true
>
export type SyncServerRejectsRawNativeMutation = Assert<
  RawNativeMutationOptions extends Parameters<typeof SyncServer.layer>[0]
    ? false
    : true
>

describe("server startup contract", () => {
  const differentPayload = Mutation.make(BookmarkRow.tag, {
    version: 1,
    event: {
      ...BookmarkRow,
      payload: BookmarkRow.payload.annotate({ identifier: "OtherBookmark" }),
    },
  })
  const differentKey = Mutation.make(BookmarkRow.tag, {
    version: 1,
    event: { ...BookmarkRow, primaryKey: () => "different-key" },
  })

  it.each([
    {
      case: "missing handler declaration",
      mutations: [],
      message: `descriptor event ${WriteBookmark.name} has no mutation`,
    },
    {
      case: "extra handler declaration",
      mutations: [WriteBookmark, WriteCharacter],
      message: `mutation event ${WriteCharacter.name} is absent from the descriptor`,
    },
    {
      case: "different payload schema under the same tag",
      mutations: [differentPayload],
      message: `event ${WriteBookmark.name} does not match the mutation schema or primary key`,
    },
    {
      case: "different primary key under the same tag",
      mutations: [differentKey],
      message: `event ${WriteBookmark.name} does not match the mutation schema or primary key`,
    },
  ] as const)(
    "rejects $case before building the native store",
    async ({ mutations, message }) => {
      const definition = { ...BookmarksDefinition, mutations }
      let storeStarted = false
      const store = ServerStore.layer({
        definition,
        authorizeAccess: () => Effect.void,
        authorizeRead: () => Effect.void,
        authorizeMutation: () => Effect.void,
        compaction: Layer.effectDiscard(
          Effect.sync(() => {
            storeStarted = true
          }),
        ),
      }).pipe(
        Layer.provide([
          Native.layerStorageMemory,
          WriteBookmark.toLayer(() => Effect.void),
          WriteCharacter.toLayer(() => Effect.void),
        ]),
      )
      const layer = Layer.unwrap(
        checkResourceEventContracts({
          bookmarks: { definition, descriptor: BookmarksDescriptor },
        }).pipe(Effect.as(store)),
      )
      await expect(
        Effect.runPromise(Effect.scoped(Layer.build(layer))),
      ).rejects.toThrow(`Invalid replica contract bookmarks: ${message}`)
      expect(storeStarted).toBe(false)
    },
  )
})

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

const resource = <Group extends EventGroup.AnyWithProps>(
  events: Group,
  parse: (value: string) => string | undefined,
) => ({
  descriptor: ReplicaDescriptor.make({
    events,
    store: {
      keySchema: Schema.NonEmptyString,
      make: (key) => EventLogMessage.StoreId.make(key),
      parse,
      journalDatabase: (key) => key,
    },
  }),
})

const policy = (name: string) => ({
  exists: (id: string) => Effect.succeed(id === name),
  authorizeRead: (_key: string, id: string) => Effect.succeed(id === name),
  authorizeWrite: (_key: string, id: string) => Effect.succeed(id === name),
})

const entry = {
  event: "A.v1",
  primaryKey: "a",
  payload: Schema.encodeSync(SchemaBinary.toCodec(Schema.Uint8Array))(
    new Uint8Array(),
  ),
}

describe("server resource policy", () => {
  it("denies unknown stores, malformed payloads and events from another resource", () => {
    const contracts = {
      a: resource(groupA, (value) => (value === "a:one" ? "one" : undefined)),
      b: resource(groupB, (value) => (value === "b:two" ? "two" : undefined)),
    }
    // @ts-expect-error Every resource in the contract needs a policy.
    makeResourcePolicy(contracts, { a: policy("one") })
    const access = makeResourcePolicy(contracts, {
      a: policy("one"),
      b: policy("two"),
    })

    expect(Effect.runSync(access.exists("unknown"))).toBe(false)
    expect(Effect.runSync(access.authorizeRead("key", "unknown"))).toBe(false)
    expect(
      Effect.runSync(access.authorizeWrite("key", "unknown", [entry])),
    ).toBe(false)
    expect(Effect.runSync(access.exists("a:one"))).toBe(true)
    expect(Effect.runSync(access.authorizeRead("key", "a:one"))).toBe(true)
    expect(Effect.runSync(access.authorizeWrite("key", "a:one", [entry]))).toBe(
      true,
    )
    for (const invalid of [
      { ...entry, payload: new Uint8Array() },
      { ...entry, event: "B.v1", primaryKey: "b" },
      { ...entry, event: "Missing.v1" },
    ]) {
      expect(
        Effect.runSync(access.authorizeWrite("key", "a:one", [invalid])),
      ).toBe(false)
    }
  })

  it("fails closed for overlapping store parsers across every dispatch operation", () => {
    const access = makeResourcePolicy(
      {
        a: resource(groupA, (value) =>
          value === "shared" ? "first" : undefined,
        ),
        b: resource(groupB, (value) =>
          value === "shared" ? "second" : undefined,
        ),
      },
      { a: policy("first"), b: policy("second") },
    )

    expect(Effect.runSync(access.exists("shared"))).toBe(false)
    expect(Effect.runSync(access.authorizeRead("key", "shared"))).toBe(false)
    expect(
      Effect.runSync(access.authorizeWrite("key", "shared", [entry])),
    ).toBe(false)
  })
})

class DecoderDependency extends Context.Service<DecoderDependency, string>()(
  "ReplicaServer/DecoderDependency",
) {}
class PolicyDependency extends Context.Service<PolicyDependency, boolean>()(
  "ReplicaServer/PolicyDependency",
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
const Serviceful = Mutation.make("Serviceful.v1", {
  version: 1,
  event: {
    tag: "Serviceful.v1",
    primaryKey: (payload) => payload,
    payload: ServicefulString,
    success: Schema.Void,
    error: Schema.Never,
  },
})
const definition = Definition.make({
  version: 1,
  models: [],
  mutations: [Serviceful],
})
const servicefulResource = resource(Serviceful.eventGroup, () => "resource")
const access = makeResourcePolicy(
  { serviceful: servicefulResource },
  {
    serviceful: policy("resource"),
  },
)
const options = {
  definition,
  authorizeAccess: () => Effect.asVoid(PolicyDependency),
  authorizeRead: () => Effect.void,
  authorizeMutation: (
    input: Parameters<
      Native.EventLogServerAuthorization["Service"]["authorizeWrite"]
    >[0],
  ) =>
    Effect.flatMap(
      access.authorizeWrite(input.publicKey, input.storeId, input.entries),
      (allowed) =>
        allowed
          ? Effect.void
          : Effect.fail(
              new Native.EventLogServerAuthError({
                ...input,
                reason: "Forbidden",
              }),
            ),
    ),
}
const store = ServerStore.layer(options).pipe(
  Layer.provide(Native.layerStorageMemory),
)
const supplyHandler = Serviceful.toLayer(() => Effect.void)
const supplyDecoder = Layer.succeed(DecoderDependency, "implementation")
const supplyPolicy = Layer.succeed(PolicyDependency, true)
const start = Layer.build(
  store.pipe(Layer.provide([supplyHandler, supplyDecoder, supplyPolicy])),
)

// Building the store without any one of these layers cannot start it.
const checkRequirements = () => {
  const missingHandler = Layer.build(
    store.pipe(Layer.provide([supplyDecoder, supplyPolicy])),
  )
  // @ts-expect-error Handler service is required.
  void Effect.runPromise(Effect.scoped(missingHandler))
  const missingSyncHandler = Layer.build(
    SyncServer.layer(options).pipe(
      Layer.provide([
        ...rpcDependencies,
        Native.layerStorageMemory,
        supplyDecoder,
        supplyPolicy,
      ]),
    ),
  )
  // @ts-expect-error The public RPC layer also requires the mutation handler service.
  void Effect.runPromise(Effect.scoped(missingSyncHandler))
  const missingDecoder = Layer.build(
    store.pipe(Layer.provide([supplyHandler, supplyPolicy])),
  )
  // @ts-expect-error Decoder service is required.
  void Effect.runPromise(Effect.scoped(missingDecoder))
  const missingPolicy = Layer.build(
    store.pipe(Layer.provide([supplyHandler, supplyDecoder])),
  )
  // @ts-expect-error Authorization service is required.
  void Effect.runPromise(Effect.scoped(missingPolicy))
}
void checkRequirements

type Assert<T extends true> = T
type SyncRequirements = Layer.Services<
  ReturnType<
    typeof SyncServer.layer<
      typeof definition,
      PolicyDependency,
      DecoderDependency,
      never
    >
  >
>
export type SyncRequiresMutationHandler = Assert<
  typeof Serviceful.handler.Identifier extends SyncRequirements ? true : false
>

describe("server store dependency flow", () => {
  it("retains the native tagged payload and service in the descriptor decoder", () => {
    const entry = {
      event: Serviceful.name,
      primaryKey: "payload",
      payload: Schema.encodeSync(SchemaBinary.toCodec(ServicefulString))(
        "payload",
      ),
    }
    const decoded = servicefulResource.descriptor.decodeEntry(entry)
    expectTypeOf<
      Effect.Services<typeof decoded>
    >().toEqualTypeOf<DecoderDependency>()
    const value = Effect.runSync(Effect.provide(decoded, supplyDecoder))
    expectTypeOf(value.event).toEqualTypeOf<{
      readonly _tag: "Serviceful.v1"
      readonly payload: string
    }>()
    expect(value.event).toEqual({ _tag: "Serviceful.v1", payload: "payload" })
    expect(value.primaryKey).toBe("payload")
  })

  it("provides mutation and decoder services and authorizes using the native event key", async () => {
    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const context = yield* start
          const payload = yield* Schema.encodeEffect(
            SchemaBinary.toCodec(ServicefulString),
          )("payload")
          const auth = Context.get(context, Native.EventLogServerAuthorization)
          const input = {
            publicKey: "key",
            storeId: EventLogMessage.StoreId.make("serviceful:resource"),
            entries: [
              new EventJournal.Entry({
                id: EventJournal.makeEntryIdUnsafe(),
                event: Serviceful.name,
                primaryKey: "payload",
                payload,
              }),
            ],
          }
          yield* auth.authorizeIdentity(input)
          yield* auth.authorizeWrite(input)
          const wrongKey = yield* Effect.flip(
            auth.authorizeWrite({
              ...input,
              entries: input.entries.map(
                (entry) =>
                  new EventJournal.Entry({
                    id: entry.id,
                    event: entry.event,
                    primaryKey: "wrong",
                    payload: entry.payload,
                  }),
              ),
            }),
          )
          expect(wrongKey.reason).toBe("Forbidden")
        }),
      ),
    )
  })
})
