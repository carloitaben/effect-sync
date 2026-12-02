import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import {
  EventGroup,
  EventJournal,
  EventLog,
  EventLogEncryption,
  EventLogMessage,
  EventRow,
} from "effect/eventlog"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Queue from "effect/Queue"
import { Reactivity } from "effect/reactivity"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  makeAppliedEntries,
  makeJournalReplay,
} from "../src/replication/JournalReplay.ts"

type ApplySource = "live" | "replay"

class CurrentApplySource extends Context.Reference<ApplySource>(
  "JournalReplayTest/CurrentApplySource",
  { defaultValue: () => "live" },
) {}

const TestRow = Schema.Struct({ id: Schema.String, name: Schema.String })

class TestPersistenceError extends Schema.TaggedError<
  TestPersistenceError,
  { readonly brand: unique symbol }
>()("TestPersistenceError", { message: Schema.String }) {}

const RowEvent = EventRow.make("TestRow.v1", {
  key: "id",
  schema: TestRow,
  error: TestPersistenceError,
})
const TestEvents = EventGroup.empty.add(RowEvent)
const TestLog = EventLog.schema(TestEvents)
const TestCompaction = EventRow.compaction(TestEvents, RowEvent)
const storeId = EventLogMessage.StoreId.make("journal-replay:test")

const makeReplica = (
  journal: EventJournal.EventJournal["Service"],
  identity: EventLog.Identity["Service"],
  applied: ReturnType<typeof makeAppliedEntries>,
  projection: Semaphore.Semaphore,
  onApply: (
    entry: EventJournal.Entry,
    row: typeof TestRow.Type,
  ) => Effect.Effect<void>,
) =>
  Effect.gen(function* () {
    const values = yield* SubscriptionRef.make<typeof TestRow.Type | undefined>(
      undefined,
    )
    const applyRow = (entry: EventJournal.Entry, row: typeof TestRow.Type) =>
      Effect.gen(function* () {
        yield* onApply(entry, row)
        yield* SubscriptionRef.set(values, row)
      })
    const applyLive = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.flatMap(CurrentApplySource, (source) =>
        source === "replay" ? effect : projection.withPermit(effect),
      )
    const handlers = EventLog.group(TestEvents, (group) =>
      group.handle(RowEvent.tag, (options) =>
        applyLive(
          EventRow.handler(RowEvent, {
            set: (row) => applyRow(options.entry, row),
            patch: (_id, fields) =>
              SubscriptionRef.update(values, (current) =>
                current === undefined ? undefined : { ...current, ...fields },
              ),
            remove: () => SubscriptionRef.set(values, undefined),
          })(options).pipe(Effect.andThen(applied.mark(options.entry))),
        ),
      ),
    )
    const scope = yield* Scope.Scope
    const context = yield* Layer.buildWithScope(
      EventLog.layer(TestLog, Layer.merge(handlers, TestCompaction)).pipe(
        Layer.provideMerge(Layer.succeed(EventJournal.EventJournal, journal)),
        Layer.provide(Layer.succeed(EventLog.Identity, identity)),
        Layer.provide(Layer.succeed(EventLog.CurrentStoreId, storeId)),
        Layer.provide(EventLogEncryption.layerSubtle),
      ),
      scope,
    )
    const registry = Context.get(context, EventLog.Registry)
    const reactivity = yield* Reactivity.make
    const replay = EventLog.makeReplayFromRemote({
      handlers: registry.handlers,
      storeId,
      identity,
      reactivity,
      reactivityKeys: registry.reactivityKeys,
      logAnnotations: { service: "JournalReplayTest", effect: "replay" },
    })
    const client = yield* EventLog.makeClient(TestLog).pipe(
      Effect.provideContext(context),
    )
    return {
      values,
      client,
      replay: (
        entry: EventJournal.Entry,
        conflicts: ReadonlyArray<EventJournal.Entry>,
      ) =>
        replay({ entry, conflicts }).pipe(
          Effect.provideService(CurrentApplySource, "replay"),
        ),
    }
  })

const row = (name: string) => ({ id: "test-row", name })

describe("journal replay through native EventLog handlers", () => {
  it.live(
    "replays durable remote entries after a lost hint and serializes with live application",
    () =>
      Effect.gen(function* () {
        const identity = yield* EventLog.makeIdentity.pipe(
          Effect.provide(EventLogEncryption.layerSubtle),
        )
        const remoteJournal = yield* EventJournal.makeMemory
        const localJournal = yield* EventJournal.makeMemory
        const localProjection = yield* Semaphore.make(1)
        const localApplied = makeAppliedEntries()
        const replayEntered = yield* Deferred.make<void>()
        const releaseReplay = yield* Deferred.make<void>()
        const recoveryCompleted = yield* Queue.bounded<number>(4)
        const applications: Array<{
          readonly id: string
          readonly name: string
          readonly source: ApplySource
        }> = []
        const local = yield* makeReplica(
          localJournal,
          identity,
          localApplied,
          localProjection,
          (entry, appliedRow) =>
            Effect.gen(function* () {
              const source = yield* CurrentApplySource
              applications.push({
                id: entry.idString,
                name: appliedRow.name,
                source,
              })
              if (source === "replay" && appliedRow.name === "missed hint") {
                yield* Deferred.succeed(replayEntered, undefined)
                yield* Deferred.await(releaseReplay)
              }
            }),
        )
        const remote = yield* makeReplica(
          remoteJournal,
          identity,
          makeAppliedEntries(),
          yield* Semaphore.make(1),
          () => Effect.void,
        )

        yield* remote.client({
          event: RowEvent.tag,
          payload: RowEvent.set(row("initial replay")).payload,
        })
        const [initialEntry] = yield* remoteJournal.entries
        if (initialEntry === undefined)
          return yield* Effect.die(
            "remote writer did not persist initial entry",
          )
        yield* localJournal.writeFromRemote({
          remoteId: EventJournal.makeRemoteIdUnsafe(),
          entries: [
            new EventJournal.RemoteEntry({
              remoteSequence: 0,
              entry: initialEntry,
            }),
          ],
          effect: () => Effect.void,
        })

        const recoveryHints = yield* Queue.dropping<void>(1)
        const coordinator = yield* makeJournalReplay(
          "native-eventlog-journal",
          localJournal,
          localApplied,
          local.replay,
          localProjection.withPermit,
          Stream.fromQueue(recoveryHints),
          (entries) =>
            Queue.offer(recoveryCompleted, entries.length).pipe(Effect.asVoid),
        )
        expect(coordinator.initialEntries.map((entry) => entry.event)).toEqual([
          RowEvent.tag,
        ])
        expect(applications.map((application) => application.name)).toEqual([
          "initial replay",
        ])

        yield* remote.client({
          event: RowEvent.tag,
          payload: RowEvent.set(row("missed hint")).payload,
        })
        const [, missedEntry] = yield* remoteJournal.entries
        if (missedEntry === undefined)
          return yield* Effect.die(
            "remote writer did not persist incremental entry",
          )
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const remoteEntry = new EventJournal.RemoteEntry({
          remoteSequence: 0,
          entry: missedEntry,
        })
        yield* localJournal.writeFromRemote({
          remoteId,
          entries: [remoteEntry],
          effect: () => Effect.void,
        })
        // A duplicate remote import is rejected by the journal; no handler
        // runs for it. The later recovery event must still catch up from disk.
        const duplicate = yield* localJournal.writeFromRemote({
          remoteId,
          entries: [remoteEntry],
          effect: () => Effect.void,
        })
        expect(
          duplicate.duplicateEntries.map((entry) => entry.idString),
        ).toEqual([missedEntry.idString])
        yield* Queue.offer(recoveryHints, undefined)
        yield* Deferred.await(replayEntered)

        const liveStarted = yield* Deferred.make<void>()
        const liveFiber = yield* Effect.forkScoped(
          Deferred.succeed(liveStarted, undefined).pipe(
            Effect.andThen(
              local.client({
                event: RowEvent.tag,
                payload: RowEvent.set(row("live write")).payload,
              }),
            ),
          ),
        )
        yield* Deferred.await(liveStarted)
        yield* Effect.yieldNow
        expect(
          applications.some((application) => application.name === "live write"),
        ).toBe(false)
        expect(
          applications.filter(
            (application) => application.id === missedEntry.idString,
          ),
        ).toHaveLength(1)

        yield* Deferred.succeed(releaseReplay, undefined)
        yield* Fiber.join(liveFiber)
        expect(yield* Queue.take(recoveryCompleted)).toBe(2)
        expect(
          applications.filter(
            (application) => application.id === missedEntry.idString,
          ),
        ).toHaveLength(1)
        expect(
          applications.filter(
            (application) => application.name === "live write",
          ),
        ).toHaveLength(1)
        expect(yield* SubscriptionRef.get(local.values)).toEqual(
          row("live write"),
        )

        // A further ordinary recovery event rereads but does not replay either
        // entry again: the native handler marked applied IDs on successful use.
        yield* Queue.offer(recoveryHints, undefined)
        expect(yield* Queue.take(recoveryCompleted)).toBe(3)
        expect(applications).toHaveLength(3)
      }),
  )
})
