import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog } from "effect/eventlog"
import * as MutableHashSet from "effect/MutableHashSet"
import * as Queue from "effect/Queue"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import { makeJournalHintStream } from "../sync/JournalHints.ts"

export const decodeRemoteId = Schema.decodeEffect(
  Schema.Uint8ArrayFromBase64.pipe(Schema.decodeTo(EventJournal.RemoteId)),
)

export const conflictsFor = (
  entries: ReadonlyArray<EventJournal.Entry>,
  entry: EventJournal.Entry,
) =>
  entries.filter(
    (candidate) =>
      candidate.event === entry.event &&
      candidate.primaryKey === entry.primaryKey &&
      EventJournal.Entry.Order(candidate, entry) > 0,
  )

/**
 * Replays durable journal entries into an in-memory projection. Journal hints
 * are lossy invalidations, so every hint rereads the journal and applies entries
 * not yet observed by this projection.
 */
export const makeAppliedEntries = () => {
  const entries = MutableHashSet.empty<string>()
  return {
    has: (entry: EventJournal.Entry) =>
      MutableHashSet.has(entries, entry.idString),
    mark: (entry: EventJournal.Entry) =>
      Effect.sync(() => MutableHashSet.add(entries, entry.idString)),
  }
}

export const makeJournalReplay = <ReplayError>(
  database: string,
  journal: EventJournal.EventJournal["Service"],
  applied: ReturnType<typeof makeAppliedEntries>,
  replay: (
    entry: EventJournal.Entry,
    conflicts: ReadonlyArray<EventJournal.Entry>,
    coldReplay?: boolean,
  ) => Effect.Effect<unknown, ReplayError, never>,
  serialize: <A, E, R>(
    effect: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E, R>,
  additionalHints?: Stream.Stream<void>,
  onRefresh?: (
    entries: ReadonlyArray<EventJournal.Entry>,
  ) => Effect.Effect<void>,
  refreshFailureLabel = "journal refresh failed",
  compactors?: EventLog.Registry["Service"]["compactors"],
) =>
  Effect.gen(function* () {
    const hintStream = yield* makeJournalHintStream(database)
    const wake = yield* Queue.dropping<void>(1)
    let dirty = false
    const signal = () => {
      dirty = true
      Queue.offerUnsafe(wake, undefined)
    }
    const hints =
      additionalHints === undefined
        ? hintStream
        : Stream.merge(hintStream, additionalHints)
    yield* hints.pipe(
      Stream.runForEach(() => Effect.sync(signal)),
      Effect.forkScoped,
    )

    const read = Effect.map(journal.entries, (entries) =>
      [...entries].sort((a, b) => EventJournal.EntryIdOrder(a.id, b.id)),
    )
    const applyMissing = Effect.gen(function* () {
      const entries = yield* read
      const missing = entries.filter((entry) => !applied.has(entry))
      yield* Effect.forEach(
        missing,
        (entry) =>
          replay(entry, conflictsFor(entries, entry)).pipe(
            Effect.andThen(applied.mark(entry)),
          ),
        { discard: true },
      )
      if (onRefresh !== undefined) yield* onRefresh(entries)
    }).pipe(serialize)

    const initialEntries = yield* read
    const coldEntries = yield* compactForColdReplay(initialEntries, compactors)
    yield* Effect.forEach(
      coldEntries,
      (entry) =>
        replay(
          entry,
          compactors?.has(entry.event)
            ? conflictsFor(initialEntries, entry)
            : [],
          true,
        ),
      {
        discard: true,
      },
    )
    yield* Effect.forEach(initialEntries, applied.mark, { discard: true })
    yield* Effect.gen(function* () {
      while (true) {
        yield* Queue.take(wake)
        while (dirty) {
          dirty = false
          yield* applyMissing.pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning(refreshFailureLabel, cause),
            ),
          )
        }
      }
    }).pipe(Effect.forkScoped)
    return { initialEntries, signal }
  })

const compactForColdReplay = (
  entries: ReadonlyArray<EventJournal.Entry>,
  compactors?: EventLog.Registry["Service"]["compactors"],
) =>
  Effect.gen(function* () {
    if (compactors === undefined || compactors.size === 0) return entries
    const groups = new Map<
      NonNullable<ReturnType<typeof compactors.get>>,
      Array<EventJournal.Entry>
    >()
    const passthrough: Array<EventJournal.Entry> = []
    for (const entry of entries) {
      const compactor = compactors.get(entry.event)
      if (compactor === undefined) {
        passthrough.push(entry)
      } else {
        const group = groups.get(compactor)
        if (group === undefined) groups.set(compactor, [entry])
        else group.push(entry)
      }
    }
    const compacted: Array<EventJournal.Entry> = [...passthrough]
    for (const [compactor, inputs] of groups) {
      yield* compactor.effect({
        entries: inputs,
        write: (entry) => Effect.sync(() => compacted.push(entry)),
      })
    }
    return compacted.sort((a, b) => EventJournal.EntryIdOrder(a.id, b.id))
  })

class PendingInspection extends Data.TaggedError("PendingInspection")<{
  readonly entries: ReadonlyArray<EventJournal.Entry>
}> {}

/**
 * `withRemoteUncommited` advances the upload checkpoint on callback success.
 * Fail with a private sentinel to inspect without acknowledging; only that
 * sentinel is recovered, leaving journal/storage failures visible.
 */
export const inspectPendingEntries = (
  journal: EventJournal.EventJournal["Service"],
  remoteId: EventJournal.RemoteId,
) =>
  journal
    .withRemoteUncommited(remoteId, (entries) =>
      Effect.fail(new PendingInspection({ entries })),
    )
    .pipe(
      Effect.as<ReadonlyArray<EventJournal.Entry>>([]),
      Effect.catchTag("PendingInspection", (error) =>
        Effect.succeed(error.entries),
      ),
    )
