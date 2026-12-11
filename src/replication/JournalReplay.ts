import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog } from "effect/eventlog"
import * as MutableHashSet from "effect/MutableHashSet"
import * as Queue from "effect/Queue"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import { makeJournalHintStream } from "./browser/JournalHints.ts"

export const decodeRemoteId = Schema.decodeEffect(
  Schema.Uint8ArrayFromBase64.pipe(Schema.decodeTo(EventJournal.RemoteId)),
)

/**
 * Snapshot-local lookup for the later entries sharing an event and primary
 * key. Buckets retain source order; native Entry.Order remains authoritative.
 */
export const makeConflictIndex = (
  entries: ReadonlyArray<EventJournal.Entry>,
) => {
  const byEvent = new Map<string, Map<string, Array<EventJournal.Entry>>>()
  for (const entry of entries) {
    let byPrimaryKey = byEvent.get(entry.event)
    if (byPrimaryKey === undefined) {
      byPrimaryKey = new Map()
      byEvent.set(entry.event, byPrimaryKey)
    }
    let bucket = byPrimaryKey.get(entry.primaryKey)
    if (bucket === undefined) {
      bucket = []
      byPrimaryKey.set(entry.primaryKey, bucket)
    }
    bucket.push(entry)
  }
  return (entry: EventJournal.Entry) =>
    (byEvent.get(entry.event)?.get(entry.primaryKey) ?? []).filter(
      (candidate) => EventJournal.Entry.Order(candidate, entry) > 0,
    )
}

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

/** Avoid building a snapshot index unless this snapshot serves multiple lookups. */
export const makeConflictLookup = (
  entries: ReadonlyArray<EventJournal.Entry>,
  lookupCount: number,
) => {
  if (lookupCount <= 1)
    return (entry: EventJournal.Entry) => conflictsFor(entries, entry)
  let indexed: ReturnType<typeof makeConflictIndex> | undefined
  return (entry: EventJournal.Entry) =>
    (indexed ??= makeConflictIndex(entries))(entry)
}

/**
 * Which durable journal entries a replica replays into its in-memory handlers.
 * Persistent verticals whose rows come from the durable account projection
 * replay `Only` their volatile event tags, or nothing at all.
 */
export type ReplaySelection =
  | { readonly _tag: "All" }
  | { readonly _tag: "Only"; readonly tags: ReadonlyArray<string> }

/** Intentional in-memory semantics: the handlers are the only row store. */
export const replayAll: ReplaySelection = { _tag: "All" }

/** No entry is replayed: structured rows come from the durable projection. */
export const replayNothing: ReplaySelection = { _tag: "Only", tags: [] }

export const replayOnly = (tags: ReadonlyArray<string>): ReplaySelection => ({
  _tag: "Only",
  tags,
})

/** True when `selection` replays at least one journal entry kind. */
export const replaysAnything = (selection: ReplaySelection) =>
  selection._tag === "All" || selection.tags.length > 0

/** Entry predicate for one selection; unselected entries stay in the journal. */
export const replaySelector =
  (selection: ReplaySelection) =>
  (entry: EventJournal.Entry): boolean => {
    if (selection._tag === "All") return true
    return selection.tags.includes(entry.event)
  }

/**
 * Replays durable journal entries into an in-memory projection. Journal hints
 * are lossy invalidations, so every hint rereads the journal and applies entries
 * not yet observed by this projection. Only entries selected for replay are
 * compacted, applied and marked; the others are never remembered.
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
  selection: ReplaySelection = replayAll,
) =>
  Effect.gen(function* () {
    // A replica that replays nothing keeps no hint channel, wake queue,
    // tracker or worker. The single raw read still feeds the diagnostic count.
    if (!replaysAnything(selection)) {
      const initialEntries = yield* journal.entries
      return { initialEntries, signal: () => {} }
    }

    const selects = replaySelector(selection)
    const ordered = (entries: ReadonlyArray<EventJournal.Entry>) =>
      [...entries]
        .filter(selects)
        .sort((a, b) => EventJournal.EntryIdOrder(a.id, b.id))

    const wake = yield* Queue.dropping<void>(1)
    let dirty = false
    const signal = () => {
      dirty = true
      Queue.offerUnsafe(wake, undefined)
    }
    // Subscribe before the initial read, starting each consumer synchronously:
    // a durable hint during hydration must wake the worker even if the entry it
    // announces is absent from the initial snapshot. Each stream keeps its own
    // fiber so the merge's lazy inner forks cannot delay listener attachment.
    const hintStream = yield* makeJournalHintStream(database)
    const listen = (stream: Stream.Stream<void>) =>
      stream.pipe(
        Stream.runForEach(() => Effect.sync(signal)),
        Effect.forkScoped({ startImmediately: true }),
      )
    yield* listen(hintStream)
    if (additionalHints !== undefined) yield* listen(additionalHints)

    const allEntries = yield* journal.entries

    const applyMissing = Effect.gen(function* () {
      const all = yield* journal.entries
      const entries = ordered(all)
      const missing = entries.filter((entry) => !applied.has(entry))
      if (missing.length > 0) {
        const conflicts = makeConflictLookup(entries, missing.length)
        yield* Effect.forEach(
          missing,
          (entry) =>
            replay(entry, conflicts(entry)).pipe(
              Effect.andThen(applied.mark(entry)),
            ),
          { discard: true },
        )
      }
      if (onRefresh !== undefined) yield* onRefresh(all)
    }).pipe(serialize)

    const initialSelected = ordered(allEntries)
    const coldEntries = yield* compactForColdReplay(initialSelected, compactors)
    const coldConflictLookups = coldEntries.filter((entry) =>
      compactors?.has(entry.event),
    )
    const coldConflicts = makeConflictLookup(
      initialSelected,
      coldConflictLookups.length,
    )
    yield* Effect.forEach(
      coldEntries,
      (entry) =>
        replay(
          entry,
          compactors?.has(entry.event) ? coldConflicts(entry) : [],
          true,
        ),
      {
        discard: true,
      },
    )
    yield* Effect.forEach(initialSelected, applied.mark, { discard: true })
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
    // The raw journal at open, for the factual diagnostic count.
    return { initialEntries: allEntries, signal }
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
