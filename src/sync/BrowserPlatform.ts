import { BrowserSocket } from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import {
  EventJournal,
  EventLog,
  EventLogRemote,
  EventLogSessionAuth,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import { RpcClient, RpcSerialization } from "effect/rpc"
import type {
  AccountReplicaPlatform,
  ReplicaConfig,
} from "./CharacterReplica.ts"
import { journalDatabase, remoteIdKey } from "./CharacterReplica.ts"
import { makeJournalHintPoster } from "./JournalHints.ts"
import { devLogin, request } from "./serverApi.ts"

const discardKey = (database: string) => `eventlog-discard:${database}`

/** DEV ONLY crude recovery: drop this replica's journal on next boot and re-sync from the server. */
export const scheduleDiscard = (config: ReplicaConfig) =>
  localStorage.setItem(discardKey(journalDatabase(config)), "1")

const discardIfScheduled = (database: string) =>
  Effect.gen(function* () {
    if (localStorage.getItem(discardKey(database)) === null) return
    yield* Effect.callback<void, Error>((resume) => {
      const request = indexedDB.deleteDatabase(database)
      request.onsuccess = () => resume(Effect.void)
      request.onerror = () =>
        resume(Effect.fail(new Error(`could not delete ${database}`)))
      request.onblocked = () =>
        resume(Effect.fail(new Error(`${database} is open elsewhere`)))
    })
    localStorage.removeItem(discardKey(database))
    localStorage.removeItem(remoteIdKey(database))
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

export const make = (serverUrl: string): AccountReplicaPlatform => ({
  journal: (database) =>
    Layer.unwrap(
      Effect.as(discardIfScheduled(database), decorateJournal(database)),
    ),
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
  remote: (_hooks, protocol) =>
    EventLogRemote.layerUnencrypted.pipe(
      Layer.provide(Layer.succeed(RpcClient.Protocol, protocol)),
    ),
  // Logs in first (DEV ONLY, insecure) so another tab of this browser logged in as someone
  // else can't make us bind our identity to the wrong user through the shared cookie.
  registerIdentity: (userId: string, identity: EventLog.Identity["Service"]) =>
    Effect.gen(function* () {
      yield* devLogin(serverUrl, userId)
      const signingPublicKey =
        yield* EventLogSessionAuth.deriveSigningPublicKey(identity)
      yield* request(`${serverUrl}/identities`, {
        method: "POST",
        body: {
          publicKey: identity.publicKey,
          signingPublicKey: Base64.encode(signingPublicKey),
        },
      })
    }),
  persistent: localStorage,
  session: sessionStorage,
})
