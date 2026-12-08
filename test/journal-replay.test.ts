import { describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog } from "effect/eventlog"
import * as Fiber from "effect/Fiber"
import * as Option from "effect/Option"
import * as PubSub from "effect/PubSub"
import * as Ref from "effect/Ref"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  inspectPendingEntries,
  makeAppliedEntries,
  makeJournalReplay,
  replayNothing,
  replayOnly,
} from "../src/replication/JournalReplay.ts"

let hintDatabaseSequence = 0

const write = (
  journal: EventJournal.EventJournal["Service"],
  event = "Row.v1",
  primaryKey = "row",
) =>
  journal.write({
    event,
    primaryKey,
    payload: Uint8Array.of(1),
    effect: (entry) => Effect.succeed(entry),
  })

describe("journal replay coordination", () => {
  it.live("tracks applied entries by exact journal ID", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const entry = yield* write(journal)
      const distinct = yield* write(journal)
      const copy = new EventJournal.Entry({
        id: EventJournal.EntryId.make(entry.id.slice()),
        event: entry.event,
        primaryKey: entry.primaryKey,
        payload: entry.payload,
      })
      const applied = makeAppliedEntries()

      expect(applied.has(copy)).toBe(false)
      yield* applied.mark(entry)
      expect(applied.has(copy)).toBe(true)
      expect(applied.has(distinct)).toBe(false)
    }),
  )

  it.live("pending inspection does not advance upload checkpoint", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      yield* write(journal)
      const remoteId = EventJournal.makeRemoteIdUnsafe()

      expect((yield* inspectPendingEntries(journal, remoteId)).length).toBe(1)
      expect((yield* inspectPendingEntries(journal, remoteId)).length).toBe(1)

      const uploaded = yield* journal.withRemoteUncommited(
        remoteId,
        (entries) => Effect.succeed(entries.length),
      )
      expect(Option.getOrNull(uploaded)).toBe(1)
      expect((yield* inspectPendingEntries(journal, remoteId)).length).toBe(0)
    }),
  )

  it.live(
    "an inspection during upload neither acknowledges nor loses entries",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        yield* write(journal)
        const remoteId = EventJournal.makeRemoteIdUnsafe()
        const entered =
          yield* Deferred.make<ReadonlyArray<EventJournal.Entry>>()
        const finish = yield* Deferred.make<void>()

        const upload = yield* Effect.forkScoped(
          journal.withRemoteUncommited(remoteId, (entries) =>
            Effect.gen(function* () {
              yield* Deferred.succeed(entered, entries)
              yield* Deferred.await(finish)
              return entries.length
            }),
          ),
        )
        const uploadEntries = yield* Deferred.await(entered)
        const inspected = yield* inspectPendingEntries(journal, remoteId)
        expect(uploadEntries.length).toBe(1)
        expect(inspected.length).toBe(1)

        yield* Deferred.succeed(finish, undefined)
        const uploadResult = yield* Fiber.join(upload)
        expect(Option.getOrNull(uploadResult)).toBe(1)
        expect((yield* inspectPendingEntries(journal, remoteId)).length).toBe(0)
      }),
  )

  it.live("propagates actual journal failures through pending inspection", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const broken: EventJournal.EventJournal["Service"] = {
        ...journal,
        withRemoteUncommited: () =>
          Effect.fail(
            new EventJournal.EventJournalError({
              method: "withRemoteUncommited",
              cause: "injected journal failure",
            }),
          ),
      }
      const result = yield* inspectPendingEntries(
        broken,
        EventJournal.makeRemoteIdUnsafe(),
      ).pipe(Effect.flip)
      expect(result).toBeInstanceOf(EventJournal.EventJournalError)
    }),
  )

  it.live(
    "replays initial and incremental entries once in id order with newer conflicts",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const applied = makeAppliedEntries()
        const newer = yield* write(journal)
        const calls: Array<{
          readonly id: string
          readonly conflicts: ReadonlyArray<string>
        }> = []
        const projection = yield* Semaphore.make(1)
        const coordinator = yield* makeJournalReplay(
          "test-journal-replay",
          journal,
          applied,
          (entry, conflicts) =>
            Effect.sync(() => {
              calls.push({
                id: entry.idString,
                conflicts: conflicts.map((conflict) => conflict.idString),
              })
            }),
          projection.withPermit,
        )
        expect(calls.map((call) => call.id)).toEqual([newer.idString])
        expect(calls[0]?.conflicts).toEqual([])

        const older = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 1 }),
          event: newer.event,
          primaryKey: newer.primaryKey,
          payload: Uint8Array.of(2),
        })
        yield* journal.writeFromRemote({
          remoteId: EventJournal.makeRemoteIdUnsafe(),
          entries: [
            new EventJournal.RemoteEntry({ remoteSequence: 0, entry: older }),
          ],
          effect: () => Effect.void,
        })
        coordinator.signal()
        yield* Effect.yieldNow

        expect(calls.map((call) => call.id)).toEqual([
          newer.idString,
          older.idString,
        ])
        expect(calls[1]?.conflicts).toEqual([newer.idString])

        coordinator.signal()
        yield* Effect.yieldNow
        expect(calls).toHaveLength(2)
      }),
  )

  it.live("uses registered native compaction only for cold replay", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const old = yield* write(journal)
      const newest = yield* write(journal)
      const applied = makeAppliedEntries()
      const replayed: Array<string> = []
      const compactors: EventLog.Registry["Service"]["compactors"] = new Map([
        [
          "Row.v1",
          {
            events: new Set(["Row.v1"]),
            remote: true,
            effect: ({ entries, write }) =>
              entries.length === 0
                ? Effect.void
                : write(entries[entries.length - 1]!),
          },
        ],
      ])
      yield* makeJournalReplay(
        "test-cold-compaction",
        journal,
        applied,
        (entry, _conflicts, coldReplay) =>
          Effect.sync(() => replayed.push(entry.idString)).pipe(
            Effect.andThen(coldReplay ? Effect.void : applied.mark(entry)),
          ),
        (effect) => effect,
        undefined,
        undefined,
        undefined,
        compactors,
      )
      expect(replayed).toEqual([newest.idString])
      expect(applied.has(old)).toBe(true)
      expect(applied.has(newest)).toBe(true)
    }),
  )

  it.live(
    "does not mark cold-replay source entries when applying the view fails",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const source = yield* write(journal)
        const applied = makeAppliedEntries()
        const compactors: EventLog.Registry["Service"]["compactors"] = new Map([
          [
            "Row.v1",
            {
              events: new Set(["Row.v1"]),
              remote: true,
              effect: ({ entries, write }) => write(entries[0]!),
            },
          ],
        ])
        const result = yield* makeJournalReplay(
          "test-cold-compaction-failure",
          journal,
          applied,
          () => Effect.fail("projection failure"),
          (effect) => effect,
          undefined,
          undefined,
          undefined,
          compactors,
        ).pipe(Effect.flip)
        expect(result).toBe("projection failure")
        expect(applied.has(source)).toBe(false)
      }),
  )

  it.live(
    "serializes incremental replay with live projection and catches up on a later wake",
    () =>
      Effect.gen(function* () {
        const journal = yield* EventJournal.makeMemory
        const applied = makeAppliedEntries()
        const projection = yield* Semaphore.make(1)
        const replayEntered = yield* Deferred.make<void>()
        const releaseReplay = yield* Deferred.make<void>()
        const liveAttempted = yield* Deferred.make<void>()
        const active = yield* SubscriptionRef.make(0)
        const maximum = yield* SubscriptionRef.make(0)
        const incrementActive = Effect.gen(function* () {
          const next = (yield* SubscriptionRef.get(active)) + 1
          yield* SubscriptionRef.set(active, next)
          yield* SubscriptionRef.update(maximum, (previous) =>
            Math.max(previous, next),
          )
        })
        const decrementActive = SubscriptionRef.update(
          active,
          (value) => value - 1,
        )

        const coordinator = yield* makeJournalReplay(
          "test-journal-live-lock",
          journal,
          applied,
          (entry) =>
            incrementActive.pipe(
              Effect.andThen(Deferred.succeed(replayEntered, undefined)),
              Effect.andThen(Deferred.await(releaseReplay)),
              Effect.ensuring(decrementActive),
              Effect.andThen(applied.mark(entry)),
            ),
          projection.withPermit,
        )
        const remoteEntry = new EventJournal.Entry({
          id: EventJournal.makeEntryIdUnsafe({ msecs: 2 }),
          event: "Row.v1",
          primaryKey: "remote-row",
          payload: Uint8Array.of(3),
        })
        yield* journal.writeFromRemote({
          remoteId: EventJournal.makeRemoteIdUnsafe(),
          entries: [
            new EventJournal.RemoteEntry({
              remoteSequence: 0,
              entry: remoteEntry,
            }),
          ],
          effect: () => Effect.void,
        })
        coordinator.signal()
        yield* Deferred.await(replayEntered)

        const live = Deferred.succeed(liveAttempted, undefined).pipe(
          Effect.andThen(
            projection.withPermit(
              incrementActive.pipe(Effect.ensuring(decrementActive)),
            ),
          ),
        )
        const liveFiber = yield* Effect.forkScoped(live)
        yield* Deferred.await(liveAttempted)
        yield* Effect.yieldNow
        expect(yield* SubscriptionRef.get(maximum)).toBe(1)
        yield* Deferred.succeed(releaseReplay, undefined)
        yield* Fiber.join(liveFiber)
        expect(yield* SubscriptionRef.get(maximum)).toBe(1)

        // A remote entry is already durable when the later wake rereads it,
        // representing a later wake after the original invalidation was missed.
        expect(applied.has(remoteEntry)).toBe(true)
      }),
  )

  it.live("replays and marks only the selected event tags", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const row = yield* write(journal, "Row.v1", "row")
      const docOne = yield* write(journal, "Doc.v1", "doc")
      const docTwo = yield* write(journal, "Doc.v1", "doc")
      const applied = makeAppliedEntries()
      const calls: Array<string> = []
      const coordinator = yield* makeJournalReplay(
        "test-selected-replay",
        journal,
        applied,
        (entry) =>
          Effect.sync(() => {
            calls.push(entry.idString)
          }),
        (effect) => effect,
        undefined,
        undefined,
        undefined,
        undefined,
        replayOnly(["Doc.v1"]),
      )
      const orderedDocs = [docOne, docTwo]
        .sort((a, b) => EventJournal.EntryIdOrder(a.id, b.id))
        .map((entry) => entry.idString)
      expect(calls).toEqual(orderedDocs)
      expect(applied.has(row)).toBe(false)
      expect(applied.has(docOne)).toBe(true)
      expect(applied.has(docTwo)).toBe(true)

      // A hint never replays or remembers the unselected rows.
      const rowTwo = yield* write(journal, "Row.v1", "row-2")
      coordinator.signal()
      yield* Effect.yieldNow
      expect(calls).toEqual(orderedDocs)
      expect(applied.has(rowTwo)).toBe(false)

      // A selected append replays exactly once.
      const docThree = yield* write(journal, "Doc.v1", "doc")
      coordinator.signal()
      yield* Effect.yieldNow
      coordinator.signal()
      yield* Effect.yieldNow
      expect(calls).toEqual([...orderedDocs, docThree.idString])
    }),
  )

  it.live("replays nothing and keeps no hint channel or tracker", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const row = yield* write(journal, "Row.v1", "row")
      const applied = makeAppliedEntries()
      const calls: Array<string> = []
      const subscribed = yield* Ref.make(0)
      const refreshed = yield* Ref.make(0)
      const coordinator = yield* makeJournalReplay(
        "test-no-replay",
        journal,
        applied,
        (entry) =>
          Effect.sync(() => {
            calls.push(entry.idString)
          }),
        (effect) => effect,
        Stream.fromEffect(Ref.update(subscribed, (seen) => seen + 1)),
        () => Ref.update(refreshed, (seen) => seen + 1),
        "no replay refresh failed",
        undefined,
        replayNothing,
      )
      yield* Effect.yieldNow
      expect(coordinator.initialEntries).toHaveLength(1)
      expect(yield* Ref.get(subscribed)).toBe(0)
      expect(yield* Ref.get(refreshed)).toBe(0)

      const second = yield* write(journal, "Row.v1", "row-2")
      coordinator.signal()
      yield* Effect.yieldNow
      expect(calls).toHaveLength(0)
      expect(applied.has(row)).toBe(false)
      expect(applied.has(second)).toBe(false)
      expect(yield* Ref.get(subscribed)).toBe(0)
      expect(yield* Ref.get(refreshed)).toBe(0)
    }),
  )

  it.live("marks no source id when a selected cold replay fails", () =>
    Effect.gen(function* () {
      const journal = yield* EventJournal.makeMemory
      const doc = yield* write(journal, "Doc.v1", "doc")
      const row = yield* write(journal, "Row.v1", "row")
      const applied = makeAppliedEntries()
      const result = yield* makeJournalReplay(
        "test-selected-cold-failure",
        journal,
        applied,
        () => Effect.fail("selected projection failure"),
        (effect) => effect,
        undefined,
        undefined,
        undefined,
        undefined,
        replayOnly(["Doc.v1"]),
      ).pipe(Effect.flip)
      expect(result).toBe("selected projection failure")
      expect(applied.has(doc)).toBe(false)
      expect(applied.has(row)).toBe(false)
    }),
  )

  it.live(
    "a selected append and its hint during the initial read are not lost",
    () =>
      Effect.gen(function* () {
        const native = yield* EventJournal.makeMemory
        const seed = yield* write(native, "Doc.v1", "doc")
        const hints = yield* PubSub.unbounded<void>()
        let intercept = true
        let appended: EventJournal.Entry | undefined
        // The first read snapshots the journal, then a peer appends a selected
        // entry and publishes its hint before that read resolves. A durable
        // BroadcastChannel hint has no replay, so a listener that is not
        // attached yet drops it.
        const journal = EventJournal.EventJournal.of({
          ...native,
          entries: Effect.suspend(() =>
            Effect.gen(function* () {
              const snapshot = yield* native.entries
              if (intercept) {
                intercept = false
                appended = yield* write(native, "Doc.v1", "doc")
                yield* PubSub.publish(hints, undefined)
              }
              return snapshot
            }),
          ),
        })
        const applied = makeAppliedEntries()
        const calls: Array<string> = []
        const replayed = yield* Deferred.make<EventJournal.Entry>()
        yield* makeJournalReplay(
          "test-hint-during-initial-read",
          journal,
          applied,
          (entry) =>
            Effect.sync(() => {
              calls.push(entry.idString)
            }),
          (effect) => effect,
          Stream.fromPubSub(hints),
          // `onRefresh` runs after the applied set is updated, so completing
          // here proves the hint was not lost before the worker attached.
          () =>
            Effect.suspend(() =>
              appended !== undefined && applied.has(appended)
                ? Deferred.succeed(replayed, appended)
                : Effect.void,
            ),
          undefined,
          undefined,
          replayOnly(["Doc.v1"]),
        )
        const barrier = yield* Deferred.await(replayed).pipe(
          Effect.timeoutOption("1 second"),
        )
        expect(Option.isSome(barrier)).toBe(true)
        expect(appended).toBeDefined()
        if (appended === undefined) return
        expect(calls).toContain(seed.idString)
        expect(calls).toContain(appended.idString)
        expect(applied.has(appended)).toBe(true)
      }),
  )

  it.live(
    "a real BroadcastChannel hint during the initial read is replayed without a second wake",
    () =>
      Effect.gen(function* () {
        const database = `test-journal-hints-${hintDatabaseSequence++}`
        const native = yield* EventJournal.makeMemory
        yield* write(native, "Doc.v1", "doc")
        const poster = new BroadcastChannel(`effect-eventlog-hints:${database}`)
        const replayed = yield* Deferred.make<EventJournal.Entry>()
        let intercept = true
        let appended: EventJournal.Entry | undefined
        // The first read snapshots the journal, then a peer appends a selected
        // entry and publishes its hint on the real durable channel before this
        // read resolves. The hint is not replayed, so it is lost unless the
        // production listener attached before the read. The pre-fix ordering
        // failed this test, and the external negative control confirms a
        // subscriber attached after the read misses the same hint.
        const journal = EventJournal.EventJournal.of({
          ...native,
          entries: Effect.suspend(() =>
            Effect.gen(function* () {
              const snapshot = yield* native.entries
              if (intercept) {
                intercept = false
                appended = yield* write(native, "Doc.v1", "doc")
                poster.postMessage({ type: "journal" })
              }
              return snapshot
            }),
          ),
        })
        const applied = makeAppliedEntries()
        yield* Effect.scoped(
          Effect.gen(function* () {
            yield* makeJournalReplay(
              database,
              journal,
              applied,
              () => Effect.void,
              (effect) => effect,
              undefined,
              // `onRefresh` runs after the applied set is updated, so completing
              // here proves the appended entry was replayed and marked.
              () =>
                Effect.suspend(() =>
                  appended !== undefined && applied.has(appended)
                    ? Deferred.succeed(replayed, appended)
                    : Effect.void,
                ),
              undefined,
              undefined,
              replayOnly(["Doc.v1"]),
            )
            // No second signal: the appended entry can only reach replay through
            // the BroadcastChannel hint. The barrier completes once it is marked.
            yield* Deferred.await(replayed)
          }),
        )
        poster.close()
        expect(appended).toBeDefined()
        if (appended === undefined) return
        expect(applied.has(appended)).toBe(true)
      }),
  )
})
