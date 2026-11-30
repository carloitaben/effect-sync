import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import {
  EventJournal,
  EventLog,
  EventLogEncryption,
  EventLogMessage,
  EventLogRemote,
  EventRow,
} from "effect/eventlog"
import * as FiberHandle from "effect/FiberHandle"
import * as Layer from "effect/Layer"
import * as Logger from "effect/Logger"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Queue from "effect/Queue"
import { Reactivity } from "effect/reactivity"
import * as References from "effect/References"
import type { RpcClient } from "effect/rpc"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as Y from "yjs"
import {
  type Character,
  CharacterCompaction,
  CharacterEvents,
  CharacterLog,
  CharacterRow,
  storeIdFor,
} from "../character/Character.ts"
import { makeJournalHintStream } from "./JournalHints.ts"
import { ServerApiFailure } from "./serverApi.ts"
import * as Bridge from "./YjsEventLogBridge.ts"

export interface ReplicaConfig {
  readonly userId: string
  readonly characterId: string
}

/**
 * Everything environment-specific. The browser uses IndexedDB, a WebSocket and
 * localStorage; tests use an in-memory journal and an in-process server.
 */
export interface ReplicaPlatform {
  readonly journal: (
    database: string,
  ) => Layer.Layer<EventJournal.EventJournal, unknown>
  readonly remote: (
    hooks: RpcClient.ConnectionHooks["Service"],
  ) => Layer.Layer<EventLogRemote.EventLogRemote, unknown, EventLog.Registry>
  /** Bind the identity to the user on the server (needs the network). */
  readonly registerIdentity: (
    userId: string,
    identity: EventLog.Identity["Service"],
  ) => Effect.Effect<void, unknown>
  /** Survives restarts of the app (identity, server remote id). */
  readonly persistent: Layer.Layer<KeyValueStore.KeyValueStore>
  /** Survives reloads of this tab only (the dev offline toggle). */
  readonly session: Layer.Layer<KeyValueStore.KeyValueStore>
}

export interface AccountReplicaPlatform extends Omit<
  ReplicaPlatform,
  "remote"
> {
  /** Directory reads must not run replica startup recovery side effects. */
  readonly directoryJournal: ReplicaPlatform["journal"]
  readonly protocol: (
    hooks: RpcClient.ConnectionHooks["Service"],
  ) => Layer.Layer<RpcClient.Protocol>
  readonly remote: (
    hooks: RpcClient.ConnectionHooks["Service"],
    protocol: RpcClient.Protocol["Service"],
  ) => Layer.Layer<EventLogRemote.EventLogRemote, unknown, EventLog.Registry>
}

export type TransportState = "disconnected" | "connected"

export type Connection = "disconnected" | "connecting" | "connected"

export interface SyncState {
  /** The dev toggle. false = we closed the transport on purpose. */
  readonly wantsOnline: boolean
  readonly connection: Connection
  /** Local entries not yet acknowledged by the server. undefined = never reached the server. */
  readonly pending: number | undefined
  /** Last time we observed connected && pending === 0. */
  readonly lastSyncAt: number | undefined
  /** When pending last went down (used to detect a stuck upload). */
  readonly lastProgressAt: number | undefined
}

export interface LoggedEvent {
  readonly at: number
  readonly source: "local" | "remote" | "rehydrate"
  readonly event: string
  readonly summary: string
}

export interface DebugState {
  readonly identityPublicKey: string
  readonly remoteId: string | undefined
  readonly journalEntries: number
  readonly recentEvents: ReadonlyArray<LoggedEvent>
  readonly logs: ReadonlyArray<string>
}

export const journalDatabase = (config: ReplicaConfig) =>
  `journal:${config.userId}:${config.characterId}`
/** The server's remote id, so pending can be counted while offline. Keyed by journal database. */
export const remoteIdKey = (database: string) =>
  `eventlog-remote-id:${database}`
const offlineKey = (config: ReplicaConfig) =>
  `eventlog-offline:${journalDatabase(config)}`
export const identityStorageKey = (userId: string) =>
  `eventlog-identity:${userId}`

export class StoredIdentityDecodeError extends Data.TaggedError(
  "StoredIdentityDecodeError",
)<{
  readonly cause: unknown
}> {}

export const readExistingIdentity = (
  storage: KeyValueStore.KeyValueStore,
  userId: string,
) =>
  Effect.gen(function* () {
    const stored = yield* storage.get(identityStorageKey(userId))
    if (stored === undefined) return undefined
    return yield* Effect.try({
      try: () => EventLog.decodeIdentityString(stored),
      catch: (cause) => new StoredIdentityDecodeError({ cause }),
    })
  })

/** One EventLog identity per (user, installation), persisted so the server's key binding stays valid. */
const loadOrCreateIdentity = (
  storage: KeyValueStore.KeyValueStore,
  userId: string,
) =>
  Effect.gen(function* () {
    const existing = yield* readExistingIdentity(storage, userId)
    if (existing !== undefined) return existing
    const identity = yield* EventLog.makeIdentity.pipe(
      Effect.provide(EventLogEncryption.layerSubtle),
    )
    yield* storage.set(
      identityStorageKey(userId),
      EventLog.encodeIdentityString(identity),
    )
    return identity
  })

const describe = (event: string, payload: unknown): string => {
  if (event === "CharacterDocumentUpdated.v1") {
    return `${(payload as { update: Uint8Array }).update.byteLength}B Yjs update`
  }
  const op = payload as { _tag: string; fields?: object }
  return op._tag === "patch" ? `patch ${JSON.stringify(op.fields)}` : op._tag
}

/** Which path is running a handler; only used to label the debug feed. */
class Source extends Context.Reference<LoggedEvent["source"]>(
  "CharacterReplica/Source",
  {
    defaultValue: () => "remote",
  },
) {}

class PendingCount extends Data.TaggedError("PendingCount")<{
  readonly count: number
}> {}

const pushLimited = <A>(list: ReadonlyArray<A>, item: A) =>
  [item, ...list].slice(0, 40)

const isAuthenticationFailure = (error: unknown): boolean => {
  if (EventLogMessage.EventLogProtocolError.is(error)) {
    return error.code === "Unauthorized"
  }
  return (
    typeof error === "object" &&
    error !== null &&
    (("cause" in error && isAuthenticationFailure(error.cause)) ||
      ("reason" in error && isAuthenticationFailure(error.reason)))
  )
}

const isAuthenticationUnavailable = (error: unknown): boolean => {
  if (
    typeof error === "object" &&
    error !== null &&
    "_tag" in error &&
    error._tag === "SessionRpcAuthUnavailable"
  ) {
    return true
  }
  return (
    typeof error === "object" &&
    error !== null &&
    (("cause" in error && isAuthenticationUnavailable(error.cause)) ||
      ("reason" in error && isAuthenticationUnavailable(error.reason)))
  )
}

/**
 * A local-first replica of one character, for one user, on one installation.
 *
 * Durable state is the journal only. The scalar projection and the Y.Doc are in memory
 * and rebuilt from the journal on every boot, so there are no two stores that could
 * disagree after a crash.
 */
export const make = Effect.fn("CharacterReplica.make")(function* (
  config: ReplicaConfig,
  platform: ReplicaPlatform,
  transport: SubscriptionRef.SubscriptionRef<TransportState>,
) {
  const scope = yield* Scope.Scope
  const persistent = Context.get(
    yield* Layer.buildWithScope(platform.persistent, scope),
    KeyValueStore.KeyValueStore,
  )
  const session = Context.get(
    yield* Layer.buildWithScope(platform.session, scope),
    KeyValueStore.KeyValueStore,
  )
  const identity = yield* loadOrCreateIdentity(persistent, config.userId)
  const debug = yield* SubscriptionRef.make<DebugState>({
    identityPublicKey: identity.publicKey,
    remoteId:
      (yield* persistent.get(remoteIdKey(journalDatabase(config)))) ??
      undefined,
    journalEntries: 0,
    recentEvents: [],
    logs: [],
  })
  const sync = yield* SubscriptionRef.make<SyncState>({
    wantsOnline: true,
    connection: "disconnected",
    pending: undefined,
    lastSyncAt: undefined,
    lastProgressAt: undefined,
  })

  // Sync failures are diagnostics, not replica state. Keep EventLog logs in the
  // developer feed and send failures to the console.
  const captureLogger = Logger.make<unknown, void>(
    ({ message, logLevel, cause, date }) => {
      const hasCause = cause.reasons.length > 0
      const text = [
        ...(Array.isArray(message) ? message : [message]).map(String),
        hasCause ? Cause.pretty(cause) : "",
      ]
        .filter(Boolean)
        .join(" | ")
      const line = `${date.toISOString().slice(11, 23)} ${logLevel} ${text}`
      if (logLevel !== "Debug" && logLevel !== "Trace")
        console.log(`[replica ${config.userId}/${config.characterId}]`, line)
      Effect.runSync(
        SubscriptionRef.update(debug, (d) => ({
          ...d,
          logs: pushLimited(d.logs, line.slice(0, 600)),
        })),
      )
      if (hasCause) {
        if (logLevel !== "Debug" && logLevel !== "Trace") {
          Effect.runSync(Effect.logError(text, cause))
        }
        const failure = Cause.findErrorOption(cause)
        if (
          Option.isSome(failure) &&
          isAuthenticationFailure(failure.value) &&
          typeof window !== "undefined"
        ) {
          window.dispatchEvent(new CustomEvent("effect-sync:auth-required"))
        }
        if (
          Option.isSome(failure) &&
          isAuthenticationUnavailable(failure.value) &&
          typeof window !== "undefined"
        ) {
          window.dispatchEvent(new CustomEvent("effect-sync:auth-unavailable"))
        }
      }
    },
  )

  return yield* build(
    config,
    platform,
    identity,
    persistent,
    session,
    sync,
    debug,
    transport,
  ).pipe(
    Effect.provideService(Logger.CurrentLoggers, new Set([captureLogger])),
    Effect.provideService(References.MinimumLogLevel, "Debug"),
  )
})

const build = Effect.fnUntraced(function* (
  config: ReplicaConfig,
  platform: ReplicaPlatform,
  identity: EventLog.Identity["Service"],
  persistent: KeyValueStore.KeyValueStore,
  session: KeyValueStore.KeyValueStore,
  sync: SubscriptionRef.SubscriptionRef<SyncState>,
  debug: SubscriptionRef.SubscriptionRef<DebugState>,
  transport: SubscriptionRef.SubscriptionRef<TransportState>,
) {
  const storeId = storeIdFor(config.characterId)
  const scope = yield* Scope.Scope
  const character = yield* SubscriptionRef.make<Option.Option<Character>>(
    Option.none(),
  )
  /** Entries this projection has already applied from any path. */
  const applied = new Set<string>()
  /** Live writes/imports and cross-tab refresh project in entry order, one at a time. */
  const projection = yield* Semaphore.make(1)
  const applyLive = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.gen(function* () {
      const source = yield* Source
      return source === "rehydrate"
        ? yield* effect
        : yield* projection.withPermit(effect)
    })

  // Handlers run for local writes, remote replay and boot replay alike. The Source
  // reference (provided by each path) only labels the debug feed.
  const recordApplied = (
    entry: EventJournal.Entry,
    event: string,
    payload: unknown,
  ) =>
    Effect.gen(function* () {
      const source = yield* Source
      applied.add(entry.idString)
      if (source === "rehydrate") return
      yield* SubscriptionRef.update(debug, (d) => ({
        ...d,
        recentEvents: pushLimited<LoggedEvent>(d.recentEvents, {
          at: Date.now(),
          source,
          event,
          summary: describe(event, payload),
        }),
      }))
    })

  const doc = new Y.Doc()

  // --- Handlers: one code path for local writes, remote replay and boot rehydration ----
  const Handlers = EventLog.group(CharacterEvents, (handlers) =>
    handlers
      .handle("CharacterRow.v1", (options) =>
        applyLive(
          EventRow.handler(CharacterRow, {
            set: (row) => SubscriptionRef.set(character, Option.some(row)),
            patch: (_id, fields) =>
              SubscriptionRef.update(
                character,
                Option.map((row) => ({ ...row, ...fields })),
              ),
            remove: () => SubscriptionRef.set(character, Option.none()),
          })(options).pipe(
            Effect.andThen(
              recordApplied(options.entry, "CharacterRow.v1", options.payload),
            ),
          ),
        ),
      )
      .handle("CharacterDocumentUpdated.v1", ({ payload, entry }) =>
        applyLive(
          Effect.sync(() => Bridge.applyFromLog(doc, payload.update)).pipe(
            Effect.andThen(
              recordApplied(entry, "CharacterDocumentUpdated.v1", payload),
            ),
          ),
        ),
      ),
  )

  const context = yield* Layer.buildWithScope(
    EventLog.layer(
      CharacterLog,
      Layer.merge(Handlers, CharacterCompaction),
    ).pipe(
      Layer.provideMerge(platform.journal(journalDatabase(config))),
      Layer.provide(Layer.succeed(EventLog.Identity, identity)),
      Layer.provide(Layer.succeed(EventLog.CurrentStoreId, storeId)),
    ),
    scope,
  )
  const registry = Context.get(context, EventLog.Registry)
  const journal = Context.get(context, EventJournal.EventJournal)

  // Listen before the boot replay so a hint that lands during it is queued, not
  // lost. The worker starts after boot has rebuilt the projection.
  const hintStream = yield* makeJournalHintStream(journalDatabase(config))
  const hintWake = yield* Queue.dropping<void>(1)
  let hintDirty = false
  const signalHint = () => {
    hintDirty = true
    Queue.offerUnsafe(hintWake, undefined)
  }
  yield* hintStream.pipe(
    Stream.runForEach(() => Effect.sync(signalHint)),
    Effect.forkScoped,
  )
  if (typeof window !== "undefined") {
    const browserEvents = Stream.mergeAll(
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
        }),
      ],
      { concurrency: 3, bufferSize: 1 },
    ).pipe(
      Stream.filter(
        (event) =>
          event.type !== "visibilitychange" ||
          document.visibilityState === "visible",
      ),
    )
    yield* browserEvents.pipe(
      Stream.runForEach(() => Effect.sync(signalHint)),
      Effect.forkScoped,
    )
  }

  // --- Boot: rebuild the in-memory state from the durable journal ----------------------
  // EventLog does not re-run handlers for entries already in the journal, so we replay
  // them through its public replay function, in id order (EventRow converges to "apply
  // all entries in id order"). A failure means a corrupt or incompatible journal: the
  // replica fails loudly instead of skipping entries.
  const entries = [...(yield* journal.entries)].sort((a, b) =>
    EventJournal.EntryIdOrder(a.id, b.id),
  )
  const replay = EventLog.makeReplayFromRemote({
    handlers: registry.handlers,
    storeId,
    identity,
    reactivity: yield* Reactivity.make,
    reactivityKeys: registry.reactivityKeys,
    logAnnotations: { service: "CharacterReplica", effect: "rehydrate" },
  })
  yield* Effect.forEach(entries, (entry) => replay({ entry, conflicts: [] }), {
    discard: true,
  }).pipe(Effect.provideService(Source, "rehydrate"), Effect.orDie)
  yield* SubscriptionRef.update(debug, (d) => ({
    ...d,
    journalEntries: entries.length,
    recentEvents: pushLimited<LoggedEvent>(d.recentEvents, {
      at: Date.now(),
      source: "rehydrate",
      event: "boot",
      summary: `rebuilt from ${entries.length} journal entries`,
    }),
  }))

  // Another tab wrote a durable entry this projection has not applied. Reread
  // the shared journal and replay only missing entries through the same boot
  // handlers: no journal append, no BroadcastChannel echo, same Y.Doc.
  const refreshMissing = Effect.gen(function* () {
    const all = [...(yield* journal.entries)].sort((a, b) =>
      EventJournal.EntryIdOrder(a.id, b.id),
    )
    const missing = all.filter((entry) => !applied.has(entry.idString))
    if (missing.length === 0) return
    yield* Effect.forEach(
      missing,
      (entry) =>
        replay({
          entry,
          // Native EventRow LWW needs the newer stored entries its remote
          // import would have supplied. A missing older entry must not
          // overwrite a newer value this projection already applied.
          conflicts: all.filter(
            (candidate) =>
              candidate.event === entry.event &&
              candidate.primaryKey === entry.primaryKey &&
              EventJournal.Entry.Order(candidate, entry) > 0,
          ),
        }),
      { discard: true },
    ).pipe(Effect.provideService(Source, "rehydrate"))
    yield* SubscriptionRef.update(debug, (d) => ({
      ...d,
      journalEntries: all.length,
    }))
  }).pipe(
    projection.withPermit,
    Effect.catchCause((cause) =>
      Effect.logWarning("journal refresh failed", cause),
    ),
  )
  yield* Effect.gen(function* () {
    while (true) {
      yield* Queue.take(hintWake)
      while (hintDirty) {
        hintDirty = false
        yield* refreshMissing
      }
    }
  }).pipe(Effect.forkScoped)

  const client = yield* EventLog.makeClient(CharacterLog).pipe(
    Effect.provideContext(context),
  )
  let pendingRevision = 0
  const invalidatePending = Effect.sync(() => pendingRevision++).pipe(
    Effect.andThen(
      SubscriptionRef.update(sync, (s) => ({ ...s, pending: undefined })),
    ),
  )
  const writeLocal = (item: Parameters<typeof client>[0]) =>
    invalidatePending.pipe(
      Effect.andThen(client(item).pipe(Effect.provideService(Source, "local"))),
      Effect.andThen(refreshPendingStatus),
    )
  const scalarCommits = yield* SubscriptionRef.make(0)

  // Bound after boot, so replayed history is never mistaken for local edits.
  const bridge = yield* Bridge.make({
    doc,
    write: (update) =>
      writeLocal({
        event: "CharacterDocumentUpdated.v1",
        payload: { characterId: config.characterId, update },
      }),
  })

  // --- Remote: built on demand, torn down by the dev "offline" toggle ------------------
  const setConnection = (connection: Connection) =>
    (connection === "connected" ? invalidatePending : Effect.void).pipe(
      Effect.andThen(
        SubscriptionRef.update(sync, (s) => ({ ...s, connection })),
      ),
    )
  const accessAllowed = yield* SubscriptionRef.make(true)
  const connectionControls = yield* Semaphore.make(1)
  const mayConnect = Effect.gen(function* () {
    const allowed = yield* SubscriptionRef.get(accessAllowed)
    const manuallyOffline =
      (yield* session.get(offlineKey(config))) !== undefined
    return allowed && !manuallyOffline
  })
  // The account-level socket may stay open for another store while this store
  // is manually offline, so transport state alone is not a store connection.
  let remoteActive = false
  const RemoteLayer = platform
    .remote({
      onConnect: setConnection("connected"),
      onDisconnect: setConnection("connecting"),
    })
    .pipe(Layer.provide(Layer.succeed(EventLog.Registry, registry)))

  const runConnection = Effect.gen(function* () {
    if (!(yield* mayConnect)) return
    yield* setConnection("connecting")
    // Idempotent on the server, so it simply runs on every connection attempt.
    yield* platform.registerIdentity(config.userId, identity)
    // EventLogRemote says Hello while it is being built, so this waits until reachable.
    // Building it registers the remote, which starts EventLog's upload/download loops.
    const remote = Context.get(
      yield* Layer.build(RemoteLayer),
      EventLogRemote.EventLogRemote,
    )
    const remoteId = Base64.encode(remote.id)
    yield* persistent.set(remoteIdKey(journalDatabase(config)), remoteId)
    yield* SubscriptionRef.update(debug, (d) => ({ ...d, remoteId }))
    remoteActive = true
    const transportState = yield* SubscriptionRef.get(transport)
    yield* setConnection(
      transportState === "connected" ? "connected" : "connecting",
    )
    return yield* Effect.never
  }).pipe(
    Effect.scoped,
    Effect.catchIf(
      (error) => error instanceof ServerApiFailure && error.status === 401,
      (error) =>
        Effect.logError(
          `Session required: ${
            error instanceof ServerApiFailure ? error.url : "authentication"
          }`,
        ),
    ),
    Effect.tapCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.void
        : Effect.logError("replica connection failed", cause),
    ),
    Effect.retry(
      Schedule.min([
        Schedule.exponential("500 millis", 1.5),
        Schedule.spaced("5 seconds"),
      ]),
    ),
    Effect.ensuring(
      Effect.sync(() => {
        remoteActive = false
      }).pipe(Effect.andThen(setConnection("disconnected"))),
    ),
  )

  yield* SubscriptionRef.changes(transport).pipe(
    Stream.runForEach((state) =>
      remoteActive
        ? setConnection(state === "connected" ? "connected" : "connecting")
        : Effect.void,
    ),
    Effect.forkScoped,
  )

  const connection = yield* FiberHandle.make()
  const connect = connectionControls.withPermit(
    Effect.gen(function* () {
      yield* session.remove(offlineKey(config))
      yield* SubscriptionRef.update(sync, (s) => ({ ...s, wantsOnline: true }))
      if (yield* SubscriptionRef.get(accessAllowed)) {
        yield* FiberHandle.run(connection, runConnection, {
          onlyIfMissing: true,
        })
      }
    }),
  )
  const disconnect = connectionControls.withPermit(
    Effect.gen(function* () {
      yield* session.set(offlineKey(config), "1")
      yield* SubscriptionRef.update(sync, (s) => ({ ...s, wantsOnline: false }))
      yield* FiberHandle.clear(connection)
    }),
  )
  const setAccessAllowed = (allowed: boolean) =>
    connectionControls.withPermit(
      Effect.gen(function* () {
        yield* SubscriptionRef.set(accessAllowed, allowed)
        if (!allowed) {
          yield* FiberHandle.clear(connection)
          return
        }
        if ((yield* session.get(offlineKey(config))) === undefined) {
          yield* FiberHandle.run(connection, runConnection, {
            onlyIfMissing: true,
          })
        }
      }),
    )

  // --- Pending = local entries the server has not acknowledged -------------------------
  const countPending = Effect.gen(function* () {
    const { remoteId } = yield* SubscriptionRef.get(debug)
    if (remoteId === undefined) return undefined
    const id = (yield* Schema.decodeUnknownEffect(Schema.Uint8ArrayFromBase64)(
      remoteId,
    )) as EventJournal.RemoteId
    // WARNING: withRemoteUncommited is the *upload* primitive: when `f` succeeds it moves
    // the upload checkpoint, i.e. marks the entries as sent. Counting with a succeeding
    // `f` silently drops offline edits. Failing on purpose keeps it read-only.
    return yield* journal
      .withRemoteUncommited(id, (es) =>
        Effect.fail(new PendingCount({ count: es.length })),
      )
      .pipe(
        Effect.as(0),
        Effect.catchTag("PendingCount", (p) => Effect.succeed(p.count)),
      )
  })
  // Polled: EventJournal has no signal for "upload acknowledged". Unchanged values are not
  // republished, so the UI does not re-render on every tick.
  // `f` returns its input when nothing changed. This loop is the only writer of these fields.
  const updateIfChanged = <A>(
    ref: SubscriptionRef.SubscriptionRef<A>,
    f: (a: A) => A,
  ) =>
    Effect.flatMap(SubscriptionRef.get(ref), (a) => {
      const next = f(a)
      return next === a ? Effect.void : SubscriptionRef.set(ref, next)
    })
  const refresh = Effect.gen(function* () {
    const revision = pendingRevision
    const journalEntries = (yield* journal.entries).length
    yield* updateIfChanged(debug, (d) =>
      d.journalEntries === journalEntries ? d : { ...d, journalEntries },
    )
    const pending = yield* countPending
    if (pending === undefined) return
    if (revision !== pendingRevision) return
    const now = Date.now()
    yield* updateIfChanged(sync, (s) => {
      const synced = s.connection === "connected" && pending === 0
      const progressed =
        s.pending === undefined || pending < s.pending || pending === 0
      if (s.pending === pending && !synced && !progressed) return s
      return {
        ...s,
        pending,
        lastProgressAt: progressed ? now : s.lastProgressAt,
        lastSyncAt: synced ? now : s.lastSyncAt,
      }
    })
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("status refresh failed", cause),
    ),
  )
  const refreshPendingStatus = refresh
  yield* refresh.pipe(
    Effect.repeat(Schedule.spaced("1 second")),
    Effect.forkScoped,
  )

  if ((yield* session.get(offlineKey(config))) === undefined) yield* connect
  else
    yield* SubscriptionRef.update(sync, (s) => ({ ...s, wantsOnline: false }))

  return {
    config,
    storeId,
    identity,
    character,
    sync,
    debug,
    doc,
    docStats: bridge.stats,
    /** Local-first LWW patch: the projection updates before this returns, the server later. */
    patch: (fields: Partial<Omit<Character, "id">>) =>
      writeLocal(CharacterRow.patch(config.characterId, fields)).pipe(
        Effect.andThen(
          SubscriptionRef.update(scalarCommits, (value) => value + 1),
        ),
      ),
    scalarCommits,
    connect,
    disconnect,
    setAccessAllowed,
    countPending,
    entries: journal.entries,
  }
})

export type Replica = Effect.Success<ReturnType<typeof make>>
