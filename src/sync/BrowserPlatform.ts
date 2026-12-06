import { BrowserSocket } from "@effect/platform-browser"
import * as BrowserKeyValueStore from "@effect/platform-browser/BrowserKeyValueStore"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import {
  EventJournal,
  EventLog,
  EventLogMessage,
  EventLogRemote,
  EventLogSessionAuth,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Rpc from "effect/rpc/Rpc"
import * as RpcClient from "effect/rpc/RpcClient"
import { RpcClientDefect, RpcClientError } from "effect/rpc/RpcClientError"
import * as RpcGroup from "effect/rpc/RpcGroup"
import * as RpcSerialization from "effect/rpc/RpcSerialization"
import * as Stream from "effect/Stream"
import * as AuthClient from "../auth/Client.ts"
import * as SessionRpc from "../auth/SessionRpc.ts"
import {
  ProjectionError,
  type ProjectionResetGate,
} from "../replication/ProjectionGate.ts"
import {
  IdentityLockUnavailable,
  replicaAddressForDatabase,
  type ReplicaAddress,
} from "../replication/ReplicaPlatform.ts"
import type { AccountReplicaPlatform } from "../replication/ReplicaPlatform.ts"
import { makeJournalHintPoster } from "./JournalHints.ts"
import { ServerApiFailure, request } from "./serverApi.ts"

const toRpcClientError = (cause: unknown) =>
  cause instanceof RpcClientError
    ? cause
    : new RpcClientError({
        reason: new RpcClientDefect({
          message: "Authenticated EventLog RPC failed",
          cause,
        }),
      })

// EventLogRemoteClient's service type predates session middleware failures.
// Keep non-protocol auth errors nested so the replica can classify them.
const normalizeError = (
  serverUrl: string,
  cause: unknown,
): RpcClientError | EventLogMessage.EventLogProtocolError => {
  if (EventLogMessage.EventLogProtocolError.is(cause)) {
    if (
      (cause.code === "Unauthorized" || cause.code === "Forbidden") &&
      typeof window !== "undefined"
    ) {
      window.dispatchEvent(
        new CustomEvent("effect-sync:auth-required", {
          detail: { serverUrl },
        }),
      )
    }
    return cause
  }
  return toRpcClientError(cause)
}

type EventLogRpcs = RpcGroup.Rpcs<typeof EventLogMessage.EventLogRemoteRpcs>
type AuthenticatedRpcs = RpcGroup.Rpcs<
  typeof SessionRpc.authenticatedEventLogRpcs
>
type AuthRpc<Tag extends string> = Rpc.ExtractTag<AuthenticatedRpcs, Tag>
type EventLogRpc<Tag extends string> = Rpc.ExtractTag<EventLogRpcs, Tag>
type BaseRemoteClient = RpcClient.RpcClient<EventLogRpcs, RpcClientError>
type ChangesOptions<
  AsQueue extends boolean,
  Discard = false,
> = RpcClient.RpcClient.Options<AuthRpc<"EventLog.Changes">, AsQueue, Discard>

const authenticatedEventLogClient = (serverUrl: string) =>
  Layer.effect(
    EventLogRemote.EventLogRemoteClient,
    Effect.gen(function* () {
      const client = yield* RpcClient.make(SessionRpc.authenticatedEventLogRpcs)
      const hello: BaseRemoteClient["EventLog.Hello"] = <
        const AsQueue extends boolean = false,
        const Discard = false,
      >(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.Hello">>,
        options?: RpcClient.RpcClient.Options<
          AuthRpc<"EventLog.Hello">,
          AsQueue,
          Discard
        >,
      ): RpcClient.RpcClient.Result<
        EventLogRpc<"EventLog.Hello">,
        RpcClientError,
        AsQueue,
        Discard
      > =>
        client["EventLog.Hello"](input, options).pipe(
          Effect.mapError(toRpcClientError),
        )
      function authenticate(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.Authenticate">>,
        options: RpcClient.RpcClient.Options<
          AuthRpc<"EventLog.Authenticate">,
          false,
          true
        >,
      ): RpcClient.RpcClient.Result<
        EventLogRpc<"EventLog.Authenticate">,
        RpcClientError,
        false,
        true
      >
      function authenticate(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.Authenticate">>,
        options?: RpcClient.RpcClient.Options<
          AuthRpc<"EventLog.Authenticate">,
          false,
          false
        >,
      ): RpcClient.RpcClient.Result<
        EventLogRpc<"EventLog.Authenticate">,
        RpcClientError,
        false,
        false
      >
      function authenticate(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.Authenticate">>,
        options?: RpcClient.RpcClient.Options<
          AuthRpc<"EventLog.Authenticate">,
          false,
          boolean
        >,
      ) {
        const request = client["EventLog.Authenticate"](input, options)
        return options?.discard === true
          ? request.pipe(Effect.mapError(toRpcClientError))
          : request.pipe(
              Effect.mapError((cause) => normalizeError(serverUrl, cause)),
            )
      }
      const writeChunked: BaseRemoteClient["EventLog.WriteChunked"] = <
        const AsQueue extends boolean = false,
        const Discard = false,
      >(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.WriteChunked">>,
        options?: RpcClient.RpcClient.Options<
          AuthRpc<"EventLog.WriteChunked">,
          AsQueue,
          Discard
        >,
      ): RpcClient.RpcClient.Result<
        EventLogRpc<"EventLog.WriteChunked">,
        RpcClientError,
        AsQueue,
        Discard
      > =>
        client["EventLog.WriteChunked"](input, options).pipe(
          Effect.mapError((cause) => normalizeError(serverUrl, cause)),
        )
      const writeSingle: BaseRemoteClient["EventLog.WriteSingle"] = <
        const AsQueue extends boolean = false,
        const Discard = false,
      >(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.WriteSingle">>,
        options?: RpcClient.RpcClient.Options<
          AuthRpc<"EventLog.WriteSingle">,
          AsQueue,
          Discard
        >,
      ): RpcClient.RpcClient.Result<
        EventLogRpc<"EventLog.WriteSingle">,
        RpcClientError,
        AsQueue,
        Discard
      > =>
        client["EventLog.WriteSingle"](input, options).pipe(
          Effect.mapError((cause) => normalizeError(serverUrl, cause)),
        )
      function changes(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.Changes">>,
        options: ChangesOptions<true>,
      ): RpcClient.RpcClient.Result<
        EventLogRpc<"EventLog.Changes">,
        RpcClientError,
        true,
        false
      >
      function changes(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.Changes">>,
        options?: ChangesOptions<false>,
      ): RpcClient.RpcClient.Result<
        EventLogRpc<"EventLog.Changes">,
        RpcClientError,
        false,
        false
      >
      function changes(
        input: Rpc.PayloadConstructor<AuthRpc<"EventLog.Changes">>,
        options?: ChangesOptions<boolean>,
      ):
        | RpcClient.RpcClient.Result<
            EventLogRpc<"EventLog.Changes">,
            RpcClientError,
            true,
            false
          >
        | RpcClient.RpcClient.Result<
            EventLogRpc<"EventLog.Changes">,
            RpcClientError,
            false,
            false
          > {
        if (options?.asQueue === true) {
          const queued = client["EventLog.Changes"](input, {
            ...options,
            asQueue: true,
          })
          return queued.pipe(
            Effect.flatMap((queue) =>
              // Preserve the native Dequeue interface while adapting middleware
              // errors into the error channel EventLogRemoteClient exposes.
              Stream.toQueue(
                Stream.fromQueue(queue).pipe(
                  Stream.mapError((cause) => normalizeError(serverUrl, cause)),
                ),
                { capacity: options.streamBufferSize ?? 16 },
              ),
            ),
          )
        }
        const stream = client["EventLog.Changes"](input, {
          ...options,
          asQueue: false,
        })
        return stream.pipe(
          Stream.mapError((cause) => normalizeError(serverUrl, cause)),
        )
      }
      const service: EventLogRemote.EventLogRemoteClient["Service"] = {
        ...client,
        "EventLog.Hello": hello,
        "EventLog.Authenticate": authenticate,
        "EventLog.WriteChunked": writeChunked,
        "EventLog.WriteSingle": writeSingle,
        "EventLog.Changes": changes,
      }
      return EventLogRemote.EventLogRemoteClient.of(service)
    }),
  )

const withIdentityLock = <A, E>(
  account: string,
  effect: Effect.Effect<A, E>,
): Effect.Effect<A, E | IdentityLockUnavailable> =>
  Effect.callback((resume) => {
    if (typeof navigator === "undefined" || navigator.locks === undefined) {
      resume(
        Effect.fail(
          new IdentityLockUnavailable({
            account,
            cause: new Error("Web Locks API is unavailable"),
          }),
        ),
      )
      return Effect.void
    }

    const controller = new AbortController()
    void navigator.locks
      .request(
        `effect-sync:eventlog-identity:${encodeURIComponent(account)}`,
        { mode: "exclusive", signal: controller.signal },
        async () => {
          const exit = await Effect.runPromiseExit(effect, {
            signal: controller.signal,
          })
          resume(
            exit._tag === "Success"
              ? Effect.succeed(exit.value)
              : Effect.failCause(exit.cause),
          )
        },
      )
      .catch((cause: unknown) => {
        if (!controller.signal.aborted) {
          resume(Effect.fail(new IdentityLockUnavailable({ account, cause })))
        }
      })

    return Effect.sync(() => controller.abort())
  })

const recoveryHints: Stream.Stream<void> =
  typeof window === "undefined"
    ? Stream.empty
    : Stream.mergeAll(
        [
          Stream.fromEventListener<Event>(window, "focus", {
            capture: false,
            passive: false,
            bufferSize: 1,
          }),
          Stream.fromEventListener<Event>(window, "pageshow", {
            capture: false,
            passive: false,
            bufferSize: 1,
          }),
          Stream.fromEventListener<Event>(document, "visibilitychange", {
            capture: false,
            passive: false,
            bufferSize: 1,
          }).pipe(Stream.filter(() => document.visibilityState === "visible")),
        ],
        { concurrency: 3, bufferSize: 1 },
      ).pipe(Stream.map(() => undefined))

/** DEV ONLY crude recovery: drop this replica's journal on next boot and re-sync from the server. */
export const scheduleDiscard = (address: ReplicaAddress) =>
  KeyValueStore.KeyValueStore.pipe(
    Effect.flatMap((storage) => storage.set(address.discardKey, "1")),
    Effect.provide(BrowserKeyValueStore.layerLocalStorage),
  )

export const discardIfScheduled = (
  database: string,
  storage: KeyValueStore.KeyValueStore,
) =>
  Effect.gen(function* () {
    const address = replicaAddressForDatabase(database)
    if ((yield* storage.get(address.discardKey)) === undefined) return
    yield* Effect.callback<void, Error>((resume) => {
      const request = indexedDB.deleteDatabase(database)
      request.onsuccess = () => resume(Effect.void)
      request.onerror = () =>
        resume(Effect.fail(new Error(`could not delete ${database}`)))
      request.onblocked = () =>
        resume(Effect.fail(new Error(`${database} is open elsewhere`)))
    })
    // The marker's absence is the reset completion proof, so the remote
    // checkpoint is removed first and the marker last. A crash between them
    // retries the delete (a no-op) and then the checkpoint removal.
    yield* storage.remove(address.remoteIdKey)
    yield* storage.remove(address.discardKey)
  })

/**
 * Read/write half of the existing scheduled-discard protocol for the
 * fence-first reset. It writes the same localStorage key `discardIfScheduled`
 * consumes; it never deletes the journal itself.
 */
export const discardGate = (
  address: ReplicaAddress,
  storage: KeyValueStore.KeyValueStore,
): ProjectionResetGate => ({
  request: storage
    .set(address.discardKey, "1")
    .pipe(
      Effect.mapError(
        (cause) => new ProjectionError({ operation: "reset", cause }),
      ),
    ),
  scheduled: storage.get(address.discardKey).pipe(
    Effect.mapBoth({
      onSuccess: (value) => value !== undefined,
      onFailure: (cause) => new ProjectionError({ operation: "reset", cause }),
    }),
  ),
})

const decorateJournal = (
  database: string,
): Layer.Layer<EventJournal.EventJournal, unknown> =>
  Layer.effect(
    EventJournal.EventJournal,
    Effect.gen(function* () {
      const post = yield* makeJournalHintPoster(database)
      const journal = yield* EventJournal.EventJournal
      return EventJournal.EventJournal.of({
        ...journal,
        // Hint only after the durable write commits. Local writes and imported
        // remote entries both need other tabs of this profile to reread the
        // shared journal: their in-memory projections do not see this write.
        writeMany: (options) =>
          journal.writeMany(options).pipe(Effect.tap(() => post)),
        writeFromRemote: (options) =>
          journal.writeFromRemote(options).pipe(Effect.tap(() => post)),
      })
    }),
  ).pipe(Layer.provide(EventJournal.layerIndexedDb({ database })))

/** Read-only directory access uses the same native stores without scheduled discard side effects. */
export const localProjection = {
  persistent: BrowserKeyValueStore.layerLocalStorage,
  journal: (database: string) => EventJournal.layerIndexedDb({ database }),
}

export const make = (serverUrl: string): AccountReplicaPlatform => ({
  resolveAddress: replicaAddressForDatabase,
  recoveryHints,
  withIdentityLock,
  directoryJournal: localProjection.journal,
  journal: (database) =>
    Layer.unwrap(
      Effect.gen(function* () {
        const storage = yield* KeyValueStore.KeyValueStore
        yield* discardIfScheduled(database, storage)
        return decorateJournal(database)
      }),
    ).pipe(Layer.provide(BrowserKeyValueStore.layerLocalStorage)),
  protocol: (hooks) =>
    RpcClient.layerProtocolSocket({ retryTransientErrors: true }).pipe(
      Layer.provide([
        BrowserSocket.layerWebSocket(
          `${serverUrl.replace(/^http/, "ws")}/eventlog`,
        ),
        RpcSerialization.layerSchemaBinary(),
        Layer.succeed(RpcClient.ConnectionHooks, hooks),
      ]),
    ),
  remote: (_hooks, protocol) => {
    const protocolLayer = Layer.succeed(RpcClient.Protocol, protocol)
    const authenticatedClient = authenticatedEventLogClient(serverUrl).pipe(
      Layer.provide(protocolLayer),
    )
    return Layer.effect(
      EventLogRemote.EventLogRemote,
      EventLogRemote.makeUnencrypted,
    ).pipe(Layer.provide(Layer.merge(protocolLayer, authenticatedClient)))
  },
  registerIdentity: (userId: string, identity: EventLog.Identity["Service"]) =>
    Effect.gen(function* () {
      const session = yield* AuthClient.session(serverUrl)
      if (session === null || session.user.id !== userId) {
        if (typeof window !== "undefined") {
          window.dispatchEvent(
            new CustomEvent("effect-sync:auth-required", {
              detail: { serverUrl },
            }),
          )
        }
        return yield* new ServerApiFailure({
          url: `${serverUrl}/api/auth/get-session`,
          status: 401,
        })
      }
      if (typeof window !== "undefined") {
        window.dispatchEvent(
          new CustomEvent("effect-sync:auth-restored", {
            detail: { serverUrl },
          }),
        )
      }
      const signingPublicKey =
        yield* EventLogSessionAuth.deriveSigningPublicKey(identity)
      yield* request(`${serverUrl}/identities`, {
        method: "POST",
        body: {
          publicKey: identity.publicKey,
          signingPublicKey: Base64.encode(signingPublicKey),
        },
      }).pipe(
        Effect.asVoid,
        Effect.tapError((error) =>
          error instanceof ServerApiFailure && error.status === 401
            ? Effect.sync(() => {
                if (typeof window !== "undefined") {
                  window.dispatchEvent(
                    new CustomEvent("effect-sync:auth-required", {
                      detail: { serverUrl },
                    }),
                  )
                }
              })
            : Effect.void,
        ),
      )
    }),
  persistent: BrowserKeyValueStore.layerLocalStorage,
  session: BrowserKeyValueStore.layerSessionStorage,
})
