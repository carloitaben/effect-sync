import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import {
  EventJournal,
  EventLog,
  EventLogEncryption,
  EventRow,
} from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Queue from "effect/Queue"
import { Reactivity } from "effect/reactivity"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  type UserPreferenceSetting,
  UserPreferenceAssignment,
  UserPreferenceCompaction,
  UserPreferenceEvents,
  preferenceStoreIdFor,
  preferencesJournalDatabaseFor,
  userPreferenceDefaults,
} from "../preferences/Preferences.ts"
import type { ReplicaPlatform } from "./CharacterReplica.ts"
import { makeJournalHintStream } from "./JournalHints.ts"

type Preferences = typeof userPreferenceDefaults
type ReplayKind = "live" | "replay"
const PreferencesLog = EventLog.schema(UserPreferenceEvents)

class PreferencesReplicaError extends Schema.TaggedError<
  PreferencesReplicaError,
  { readonly brand: unique symbol }
>()("PreferencesReplicaError", {
  operation: Schema.Literals(["open", "replay", "sync"]),
  message: Schema.String,
  cause: Schema.Unknown,
}) {}

const mapReplicaError = <A, E, R>(
  operation: PreferencesReplicaError["operation"],
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, PreferencesReplicaError, R> =>
  effect.pipe(
    Effect.mapError(
      (error) =>
        new PreferencesReplicaError({
          operation,
          message: error instanceof Error ? error.message : String(error),
          cause: error,
        }),
    ),
  )

const identityStorageKey = (userId: string) =>
  `preferences-eventlog-identity:${userId}`

const loadOrCreateIdentity = (
  storage: KeyValueStore.KeyValueStore,
  userId: string,
) =>
  Effect.gen(function* () {
    const storageKey = identityStorageKey(userId)
    const stored = yield* storage.get(storageKey)
    if (stored !== undefined) return EventLog.decodeIdentityString(stored)
    const identity = yield* EventLog.makeIdentity.pipe(
      Effect.provide(EventLogEncryption.layerSubtle),
    )
    yield* storage.set(storageKey, EventLog.encodeIdentityString(identity))
    return identity
  })

class ReplaySource extends Context.Reference<ReplayKind>(
  "PreferencesReplica/ReplaySource",
  {
    defaultValue: () => "live",
  },
) {}

export const make = Effect.fn("PreferencesReplica.make")(function* (
  userId: string,
  platform: ReplicaPlatform,
) {
  const scope = yield* Scope.Scope
  const storage = Context.get(
    yield* Layer.buildWithScope(platform.persistent, scope),
    KeyValueStore.KeyValueStore,
  )
  const identity = yield* loadOrCreateIdentity(storage, userId)
  const storeId = preferenceStoreIdFor(userId)
  const database = preferencesJournalDatabaseFor(userId)
  const values = yield* SubscriptionRef.make<Preferences>(
    userPreferenceDefaults,
  )
  const applied = new Set<string>()
  const projection = yield* Semaphore.make(1)

  const applyLive = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.flatMap(ReplaySource, (source) =>
      source === "replay" ? effect : projection.withPermit(effect),
    )

  const assign = (setting: UserPreferenceSetting, value: boolean) =>
    SubscriptionRef.update(values, (current) => ({
      ...current,
      [setting]: value,
    }))

  const Handlers = EventLog.group(UserPreferenceEvents, (handlers) =>
    handlers.handle("UserPreferenceAssignment.v1", (options) =>
      applyLive(
        EventRow.handler(UserPreferenceAssignment, {
          set: (row) => assign(row.setting, row.value),
          patch: (setting, fields) =>
            fields.value === undefined
              ? Effect.void
              : assign(setting, fields.value),
          remove: (setting) => assign(setting, userPreferenceDefaults[setting]),
        })(options).pipe(
          Effect.andThen(
            Effect.sync(() => applied.add(options.entry.idString)),
          ),
        ),
      ),
    ),
  )
  const context = yield* mapReplicaError(
    "open",
    Layer.buildWithScope(
      EventLog.layer(
        PreferencesLog,
        Layer.merge(Handlers, UserPreferenceCompaction),
      ).pipe(
        Layer.provideMerge(platform.journal(database)),
        Layer.provide(Layer.succeed(EventLog.Identity, identity)),
        Layer.provide(Layer.succeed(EventLog.CurrentStoreId, storeId)),
      ),
      scope,
    ),
  )
  const registry = Context.get(context, EventLog.Registry)
  const journal = Context.get(context, EventJournal.EventJournal)
  const reactivity = yield* Reactivity.make
  const replay = EventLog.makeReplayFromRemote({
    handlers: registry.handlers,
    storeId,
    identity,
    reactivity,
    reactivityKeys: registry.reactivityKeys,
    logAnnotations: {
      service: "PreferencesReplica",
      effect: "replay",
    },
  })

  const hintStream = yield* makeJournalHintStream(database)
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

  const initial = [...(yield* journal.entries)].sort((a, b) =>
    EventJournal.EntryIdOrder(a.id, b.id),
  )
  yield* mapReplicaError(
    "replay",
    Effect.forEach(initial, (entry) => replay({ entry, conflicts: [] }), {
      discard: true,
    }).pipe(Effect.provideService(ReplaySource, "replay")),
  )

  const refreshMissing = Effect.gen(function* () {
    const entries = [...(yield* journal.entries)].sort((a, b) =>
      EventJournal.EntryIdOrder(a.id, b.id),
    )
    const missing = entries.filter((entry) => !applied.has(entry.idString))
    yield* Effect.forEach(
      missing,
      (entry) =>
        replay({
          entry,
          conflicts: entries.filter(
            (candidate) =>
              candidate.event === entry.event &&
              candidate.primaryKey === entry.primaryKey &&
              EventJournal.Entry.Order(candidate, entry) > 0,
          ),
        }),
      { discard: true },
    ).pipe(Effect.provideService(ReplaySource, "replay"))
  }).pipe(
    (effect) => projection.withPermit(effect),
    Effect.catchCause((cause) =>
      Effect.logWarning("preference journal refresh failed", cause),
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

  const client = yield* EventLog.makeClient(PreferencesLog).pipe(
    Effect.provideContext(context),
  )
  const remote = platform
    .remote({ onConnect: Effect.void, onDisconnect: Effect.void })
    .pipe(Layer.provide(Layer.succeed(EventLog.Registry, registry)))
  const connect = mapReplicaError(
    "sync",
    Effect.gen(function* () {
      yield* platform.registerIdentity(userId, identity)
      yield* Layer.build(remote)
      return yield* Effect.never
    }).pipe(Effect.scoped),
  ).pipe(
    Effect.tapError((error) =>
      Effect.logWarning("preference sync connection failed", {
        operation: error.operation,
        message: error.message,
      }),
    ),
    Effect.retry(
      Schedule.min([
        Schedule.exponential("500 millis", 1.5),
        Schedule.spaced("5 seconds"),
      ]),
    ),
  )
  yield* connect.pipe(Effect.forkScoped)

  return {
    values,
    set: Effect.fn("PreferencesReplica.set")(function* (
      setting: UserPreferenceSetting,
      value: boolean,
    ) {
      yield* client(UserPreferenceAssignment.set({ setting, value }))
    }),
  }
})

export type PreferencesReplica = Effect.Success<ReturnType<typeof make>>
