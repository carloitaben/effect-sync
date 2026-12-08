import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog, EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import { Reactivity } from "effect/reactivity"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  Character,
  CharacterCompaction,
  CharacterEvents,
  CharacterLog,
  CharacterRow,
  OutfitRow,
  storeIdFor,
} from "../src/character/Character.ts"
import { conflictsFor } from "../src/replication/JournalReplay.ts"
import { journalOnlyHandler } from "../src/replication/projection/MemoryProjection.ts"

export const characterRowHandler = (
  character: SubscriptionRef.SubscriptionRef<Option.Option<Character>>,
) =>
  EventRow.handler(CharacterRow, {
    set: (row) => SubscriptionRef.set(character, Option.some(row)),
    patch: (_id, fields) =>
      SubscriptionRef.update(
        character,
        Option.map((row) => ({ ...row, ...fields })),
      ),
    remove: () => SubscriptionRef.set(character, Option.none()),
  })

/**
 * Make a read-only scalar projector for an existing identity. It starts from an
 * explicit trusted seed (the existing server-authorized directory snapshot row,
 * or None) and replays native EventRow set/patch/remove over it. The seed is
 * never a journal entry, a previous overlay, or a merged projection. The
 * supplied entries are never appended to a journal.
 */
export const makeCharacterScalarProjector = Effect.fn(
  "CharacterScalarProjection.make",
)(function* (
  identity: EventLog.Identity["Service"],
  characterId: string,
  seed: Option.Option<Character>,
) {
  const character = yield* SubscriptionRef.make<Option.Option<Character>>(seed)
  const journal = yield* EventJournal.makeMemory
  const handlers = EventLog.group(CharacterEvents, (items) =>
    items
      .handle(CharacterRow.tag, characterRowHandler(character))
      .handle("CharacterDocumentUpdated.v1", () => Effect.void)
      .handle(OutfitRow.tag, journalOnlyHandler(OutfitRow)),
  )
  const context = yield* Layer.build(
    EventLog.layer(
      CharacterLog,
      Layer.merge(handlers, CharacterCompaction),
    ).pipe(
      Layer.provide(Layer.succeed(EventJournal.EventJournal, journal)),
      Layer.provide(Layer.succeed(EventLog.Identity, identity)),
      Layer.provide(
        Layer.succeed(EventLog.CurrentStoreId, storeIdFor(characterId)),
      ),
    ),
  )
  const registry = Context.get(context, EventLog.Registry)
  return (entries: ReadonlyArray<EventJournal.Entry>) =>
    Effect.gen(function* () {
      const reactivity = yield* Reactivity.make
      const sorted = [...entries].sort((a, b) =>
        EventJournal.EntryIdOrder(a.id, b.id),
      )
      const replay = EventLog.makeReplayFromRemote({
        handlers: registry.handlers,
        storeId: storeIdFor(characterId),
        identity,
        reactivity,
        reactivityKeys: registry.reactivityKeys,
        logAnnotations: {
          service: "CharacterScalarProjection",
          effect: "replay",
        },
      })
      for (const entry of sorted) {
        if (entry.event !== CharacterRow.tag) continue
        const conflicts = conflictsFor(sorted, entry)
        yield* replay({ entry, conflicts })
      }
      return yield* SubscriptionRef.get(character)
    })
})
