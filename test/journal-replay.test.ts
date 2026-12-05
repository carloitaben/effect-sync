import { describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog } from "effect/eventlog"
import * as Fiber from "effect/Fiber"
import * as Option from "effect/Option"
import * as Semaphore from "effect/Semaphore"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  inspectPendingEntries,
  makeAppliedEntries,
  makeJournalReplay,
} from "../src/replication/JournalReplay.ts"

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
          (effect) => projection.withPermit(effect),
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
          (effect) => projection.withPermit(effect),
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
        const maxWhileReplayBlocked = yield* SubscriptionRef.get(maximum)
        expect(maxWhileReplayBlocked).toBe(1)
        yield* Deferred.succeed(releaseReplay, undefined)
        yield* Fiber.join(liveFiber)
        const maxAfterReplay = yield* SubscriptionRef.get(maximum)
        expect(maxAfterReplay).toBe(1)

        // A remote entry is already durable when the later wake rereads it,
        // representing a later wake after the original invalidation was missed.
        expect(applied.has(remoteEntry)).toBe(true)
      }),
  )
})
