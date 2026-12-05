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

type ApplySource = "live" | "replay" | "cold-replay"

class CurrentApplySource extends Context.Reference<ApplySource>(
  "JournalReplayTest/CurrentApplySource",
  { defaultValue: () => "live" },
) {}

const TestRow = Schema.Struct({ id: Schema.String, name: Schema.String })

class TestPersistenceError extends Schema.TaggedError<
  TestPersistenceError,
  { readonly brand: unique symbol }
>()("TestPersistenceError", { message: Schema.String }) {}

class ReplayTestError extends Schema.TaggedError<
  ReplayTestError,
  { readonly brand: unique symbol }
>()("ReplayTestError", { cause: Schema.Defect() }) {}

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
    const applicationIds: Array<string> = []
    const applyRow = (entry: EventJournal.Entry, row: typeof TestRow.Type) =>
      Effect.gen(function* () {
        yield* onApply(entry, row)
        yield* SubscriptionRef.set(values, row)
      })
    const applyLive = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.flatMap(CurrentApplySource, (source) =>
        source !== "live" ? effect : projection.withPermit(effect),
      )
    const handlers = EventLog.group(TestEvents, (group) =>
      group.handle(RowEvent.tag, (options) =>
        applyLive(
          Effect.flatMap(CurrentApplySource, (source) =>
            EventRow.handler(RowEvent, {
              set: (row) => applyRow(options.entry, row),
              patch: (_id, fields) =>
                SubscriptionRef.update(values, (current) =>
                  current === undefined ? undefined : { ...current, ...fields },
                ),
              remove: () => SubscriptionRef.set(values, undefined),
            })(options).pipe(
              Effect.tap(() =>
                Effect.sync(() => applicationIds.push(options.entry.idString)),
              ),
              Effect.andThen(
                source === "cold-replay"
                  ? Effect.void
                  : applied.mark(options.entry),
              ),
            ),
          ),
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
      applicationIds,
      client,
      replay: (
        entry: EventJournal.Entry,
        conflicts: ReadonlyArray<EventJournal.Entry>,
        coldReplay = false,
      ) =>
        // The native replay function carries an intrinsic unknown error; map it immediately below.
        // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- native makeReplayFromRemote E; mapped to ReplayTestError
        replay({ entry, conflicts }).pipe(
          // Native replay exposes an unknown error; give the test boundary a tagged shape.
          Effect.mapError((cause) => new ReplayTestError({ cause })),
          Effect.provideService(
            CurrentApplySource,
            coldReplay ? "cold-replay" : "replay",
          ),
        ),
      compactors: registry.compactors,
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
        const remoteProjection = yield* Semaphore.make(1)
        const remote = yield* makeReplica(
          remoteJournal,
          identity,
          makeAppliedEntries(),
          remoteProjection,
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
          (effect) => localProjection.withPermit(effect),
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
        const firstRecovery = yield* Queue.take(recoveryCompleted)
        expect(firstRecovery).toBe(2)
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
        const liveRow = yield* SubscriptionRef.get(local.values)
        expect(liveRow).toEqual(row("live write"))

        // A further ordinary recovery event rereads but does not replay either
        // entry again: the native handler marked applied IDs on successful use.
        yield* Queue.offer(recoveryHints, undefined)
        const secondRecovery = yield* Queue.take(recoveryCompleted)
        expect(secondRecovery).toBe(3)
        expect(applications).toHaveLength(3)
      }),
  )

  it.live(
    "keeps original conflicts and source IDs through native cold compaction and later hints",
    () =>
      Effect.gen(function* () {
        const identity = yield* EventLog.makeIdentity.pipe(
          Effect.provide(EventLogEncryption.layerSubtle),
        )
        const sourceJournal = yield* EventJournal.makeMemory
        const sourceProjection = yield* Semaphore.make(1)
        const source = yield* makeReplica(
          sourceJournal,
          identity,
          makeAppliedEntries(),
          sourceProjection,
          () => Effect.void,
        )
        yield* source.client({
          event: RowEvent.tag,
          payload: RowEvent.set(row("initial")).payload,
        })
        yield* source.client({
          event: RowEvent.tag,
          payload: RowEvent.patch("test-row", { name: "patched" }).payload,
        })
        yield* source.client({
          event: RowEvent.tag,
          payload: RowEvent.remove("test-row").payload,
        })
        yield* source.client({
          event: RowEvent.tag,
          payload: RowEvent.set(row("recreated")).payload,
        })
        const originals = yield* sourceJournal.entries
        expect(originals).toHaveLength(4)

        const makeLocal = (compact: boolean) =>
          Effect.gen(function* () {
            const journal = yield* EventJournal.makeMemory
            yield* journal.writeFromRemote({
              remoteId: EventJournal.makeRemoteIdUnsafe(),
              entries: originals.map(
                (entry, remoteSequence) =>
                  new EventJournal.RemoteEntry({ remoteSequence, entry }),
              ),
              effect: () => Effect.void,
            })
            const applied = makeAppliedEntries()
            const replicaProjection = yield* Semaphore.make(1)
            const replica = yield* makeReplica(
              journal,
              identity,
              applied,
              replicaProjection,
              () => Effect.void,
            )
            const projection = yield* Semaphore.make(1)
            const completions = yield* Queue.unbounded<number>()
            const recoveryHints = yield* Queue.dropping<void>(1)
            const coordinator = yield* makeJournalReplay(
              "native-row-cold-replay",
              journal,
              applied,
              replica.replay,
              (effect) => projection.withPermit(effect),
              Stream.fromQueue(recoveryHints),
              (entries) =>
                Queue.offer(completions, entries.length).pipe(Effect.asVoid),
              "native row refresh failed",
              compact ? replica.compactors : undefined,
            )
            return { journal, applied, replica, coordinator, completions }
          })

        const raw = yield* makeLocal(false)
        const cold = yield* makeLocal(true)
        const rawRow = yield* SubscriptionRef.get(raw.replica.values)
        const coldRow = yield* SubscriptionRef.get(cold.replica.values)
        expect(rawRow).toEqual(row("recreated"))
        expect(coldRow).toEqual(rawRow)
        expect(cold.replica.applicationIds.length).toBeLessThan(
          raw.replica.applicationIds.length,
        )
        expect(cold.replica.applicationIds).toHaveLength(1)
        expect(originals.every((entry) => cold.applied.has(entry))).toBe(true)
        expect(
          (yield* cold.journal.entries).map((entry) => entry.idString),
        ).toEqual(originals.map((entry) => entry.idString))

        const olderPatch = originals[1]
        const olderRemove = originals[2]
        if (olderPatch === undefined || olderRemove === undefined) {
          return yield* Effect.die("source row operations were not persisted")
        }
        const lateEntries = [
          new EventJournal.Entry({
            id: EventJournal.makeEntryIdUnsafe({ msecs: 1 }),
            event: olderPatch.event,
            primaryKey: olderPatch.primaryKey,
            payload: olderPatch.payload,
          }),
          new EventJournal.Entry({
            id: EventJournal.makeEntryIdUnsafe({ msecs: 2 }),
            event: olderRemove.event,
            primaryKey: olderRemove.primaryKey,
            payload: olderRemove.payload,
          }),
        ]
        const importLate = (journal: EventJournal.EventJournal["Service"]) =>
          journal.writeFromRemote({
            remoteId: EventJournal.makeRemoteIdUnsafe(),
            entries: lateEntries.map(
              (entry, remoteSequence) =>
                new EventJournal.RemoteEntry({ remoteSequence, entry }),
            ),
            effect: () => Effect.void,
          })
        yield* importLate(raw.journal)
        yield* importLate(cold.journal)
        raw.coordinator.signal()
        cold.coordinator.signal()
        const rawCompletions = yield* Queue.take(raw.completions)
        const coldCompletions = yield* Queue.take(cold.completions)
        expect(rawCompletions).toBe(originals.length + 2)
        expect(coldCompletions).toBe(originals.length + 2)
        const afterLate = yield* SubscriptionRef.get(cold.replica.values)
        expect(afterLate).toEqual(row("recreated"))
        expect(
          cold.replica.applicationIds.filter((id) =>
            originals.some((entry) => entry.idString === id),
          ),
        ).toHaveLength(1)

        yield* source.client({
          event: RowEvent.tag,
          payload: RowEvent.set(row("newer recreate")).payload,
        })
        const newest = (yield* sourceJournal.entries).at(-1)
        if (newest === undefined) {
          return yield* Effect.die("new recreate was not persisted")
        }
        const importNewest = (journal: EventJournal.EventJournal["Service"]) =>
          journal.writeFromRemote({
            remoteId: EventJournal.makeRemoteIdUnsafe(),
            entries: [
              new EventJournal.RemoteEntry({
                remoteSequence: 0,
                entry: newest,
              }),
            ],
            effect: () => Effect.void,
          })
        yield* importNewest(raw.journal)
        yield* importNewest(cold.journal)
        raw.coordinator.signal()
        cold.coordinator.signal()
        yield* Queue.take(raw.completions)
        yield* Queue.take(cold.completions)
        const coldNewerRow = yield* SubscriptionRef.get(cold.replica.values)
        const rawNewerRow = yield* SubscriptionRef.get(raw.replica.values)
        expect(coldNewerRow).toEqual(row("newer recreate"))
        expect(coldNewerRow).toEqual(rawNewerRow)

        const restartApplied = makeAppliedEntries()
        const restartProjection = yield* Semaphore.make(1)
        const restarted = yield* makeReplica(
          cold.journal,
          identity,
          restartApplied,
          restartProjection,
          () => Effect.void,
        )
        yield* makeJournalReplay(
          "native-row-cold-restart",
          cold.journal,
          restartApplied,
          restarted.replay,
          (effect) => effect,
          undefined,
          undefined,
          "native row restart failed",
          restarted.compactors,
        )
        const restartedRow = yield* SubscriptionRef.get(restarted.values)
        expect(restartedRow).toEqual(row("newer recreate"))
        expect(
          (yield* cold.journal.entries).map((entry) => entry.idString).sort(),
        ).toEqual(
          [...originals, ...lateEntries, newest]
            .map((entry) => entry.idString)
            .sort(),
        )
      }),
  )

  it.live(
    "retries a partially applied cold view without marking any source early",
    () =>
      Effect.gen(function* () {
        const identity = yield* EventLog.makeIdentity.pipe(
          Effect.provide(EventLogEncryption.layerSubtle),
        )
        const sourceJournal = yield* EventJournal.makeMemory
        const sourceProjection = yield* Semaphore.make(1)
        const source = yield* makeReplica(
          sourceJournal,
          identity,
          makeAppliedEntries(),
          sourceProjection,
          () => Effect.void,
        )
        yield* source.client({
          event: RowEvent.tag,
          payload: RowEvent.set({ id: "one", name: "first" }).payload,
        })
        yield* source.client({
          event: RowEvent.tag,
          payload: RowEvent.set({ id: "two", name: "second" }).payload,
        })
        const originals = yield* sourceJournal.entries
        const journal = yield* EventJournal.makeMemory
        yield* journal.writeFromRemote({
          remoteId: EventJournal.makeRemoteIdUnsafe(),
          entries: originals.map(
            (entry, remoteSequence) =>
              new EventJournal.RemoteEntry({ remoteSequence, entry }),
          ),
          effect: () => Effect.void,
        })
        const applied = makeAppliedEntries()
        const projection = yield* Semaphore.make(1)
        const replica = yield* makeReplica(
          journal,
          identity,
          applied,
          projection,
          () => Effect.void,
        )
        const second = originals[1]
        if (second === undefined) {
          return yield* Effect.die("second source row was not persisted")
        }
        let failAfterApply = true
        const apply = (
          entry: EventJournal.Entry,
          conflicts: ReadonlyArray<EventJournal.Entry>,
          coldReplay?: boolean,
        ) =>
          replica.replay(entry, conflicts, coldReplay).pipe(
            Effect.andThen(
              entry.idString === second.idString && failAfterApply
                ? Effect.sync(() => {
                    failAfterApply = false
                  }).pipe(Effect.andThen(Effect.fail("after partial apply")))
                : Effect.void,
            ),
          )
        const failed = yield* makeJournalReplay(
          "native-cold-replay-partial-failure",
          journal,
          applied,
          apply,
          (effect) => projection.withPermit(effect),
          undefined,
          undefined,
          "cold replay failed",
          replica.compactors,
        ).pipe(Effect.flip)
        expect(failed).toBe("after partial apply")
        expect(originals.every((entry) => !applied.has(entry))).toBe(true)
        const partiallyAppliedRow = yield* SubscriptionRef.get(replica.values)
        expect(partiallyAppliedRow).toEqual({
          id: "two",
          name: "second",
        })
        expect(replica.applicationIds).toHaveLength(2)

        yield* makeJournalReplay(
          "native-cold-replay-partial-retry",
          journal,
          applied,
          replica.replay,
          (effect) => projection.withPermit(effect),
          undefined,
          undefined,
          "cold replay retry failed",
          replica.compactors,
        )
        expect(originals.every((entry) => applied.has(entry))).toBe(true)
        const retriedRow = yield* SubscriptionRef.get(replica.values)
        expect(retriedRow).toEqual({
          id: "two",
          name: "second",
        })
        expect(replica.applicationIds).toHaveLength(4)
      }),
  )
})
