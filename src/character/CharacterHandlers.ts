import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as Mutation from "../replication/Mutation.ts"
import { makeMapProjection } from "../replication/projection/MemoryProjection.ts"
import {
  type Character,
  CharacterRow,
  ListOutfits,
  OutfitRow,
  ReadCharacter,
  ReadCharacterInitialized,
  ReadOutfit,
  UpdateCharacterDocument,
  WriteCharacter,
  WriteOutfit,
} from "./Character.ts"
import { Local } from "./CharacterLocal.ts"
import {
  CharacterProjection,
  applyCharacterPresence,
  characterPresenceOf,
  outfitsOf,
  resolveCharacter,
  type CharacterPresence,
} from "./CharacterProjection.ts"
import type { Outfit } from "./Outfit.ts"
import * as Bridge from "./YjsEventLogBridge.ts"

/**
 * Explicit in-memory projection for tests and the memory adapter. It owns only
 * native EventRow state; journal commits still flow through BrowserReplica.
 */
const makeProjection = Effect.gen(function* () {
  return {
    presence: yield* SubscriptionRef.make<CharacterPresence | undefined>(
      undefined,
    ),
    initializationLock: yield* Semaphore.make(1),
    outfits: yield* makeMapProjection<Outfit, string>(OutfitRow.keyOf),
  }
})

/** Internal mutable projection; only the query handlers and bridge expose views. */
export class Projection extends Context.Service<
  Projection,
  Effect.Success<typeof makeProjection>
>()("CharacterReplica/Projection") {}

export const projectionLayer = Layer.effect(Projection, makeProjection)

const characterFrom = (
  presence: CharacterPresence | undefined,
  seed: Option.Option<Character>,
) => {
  const character = resolveCharacter(
    presence,
    Option.getOrUndefined(seed),
  ).character
  return character === undefined ? Option.none() : Option.some(character)
}

const readCharacterMemory = ReadCharacter.toLayer(
  Effect.gen(function* () {
    const state = yield* Projection
    const local = yield* Local
    return () =>
      Effect.map(
        Effect.all([
          SubscriptionRef.get(state.presence),
          SubscriptionRef.get(local.seed),
        ]),
        ([presence, seed]) => characterFrom(presence, seed),
      )
  }),
)

const readCharacterInitializedMemory = ReadCharacterInitialized.toLayer(
  Effect.gen(function* () {
    const state = yield* Projection
    const local = yield* Local
    return () =>
      Effect.map(
        Effect.all([
          SubscriptionRef.get(state.presence),
          SubscriptionRef.get(local.seed),
        ]),
        ([presence, seed]) =>
          resolveCharacter(presence, Option.getOrUndefined(seed)).provenance !==
          "none",
      )
  }),
)

const readOutfitMemory = ReadOutfit.toLayer(
  Effect.map(
    Projection,
    (state) =>
      ({ payload }) =>
        state.outfits.get(OutfitRow.keyOf(payload)),
  ),
)

const listOutfitsMemory = ListOutfits.toLayer(
  Effect.map(Projection, (state) => () => state.outfits.all),
)

export const memoryQueryLayer = Layer.mergeAll(
  readCharacterMemory,
  readCharacterInitializedMemory,
  readOutfitMemory,
  listOutfitsMemory,
)

const writeCharacterMemory = WriteCharacter.toLayer(
  Effect.gen(function* () {
    const state = yield* Projection
    const handler = EventRow.handler(CharacterRow, {
      set: (row) =>
        SubscriptionRef.set(
          state.presence,
          applyCharacterPresence(undefined, { _tag: "set", row }),
        ),
      patch: (_id, fields) =>
        SubscriptionRef.update(state.presence, (current) =>
          applyCharacterPresence(current, { _tag: "patch", fields }),
        ),
      remove: () =>
        SubscriptionRef.update(state.presence, (current) =>
          applyCharacterPresence(current, { _tag: "remove" }),
        ),
    })
    return (input) =>
      state.initializationLock.withPermit(
        Effect.uninterruptible(handler(input)),
      )
  }),
)

const writeOutfitMemory = WriteOutfit.toLayer(
  Effect.map(Projection, ({ outfits }) => {
    const apply = EventRow.handler(OutfitRow, {
      set: outfits.set,
      patch: (key, fields) => outfits.patch(OutfitRow.keyOf(key), fields),
      remove: (key) => outfits.remove(OutfitRow.keyOf(key)),
    })
    return (input) => apply(input)
  }),
)

const documentLayer = UpdateCharacterDocument.toLayer(
  Effect.map(
    Local,
    (local) =>
      ({ payload }) =>
        Effect.sync(() => Bridge.applyFromLog(local.doc, payload.update)),
  ),
)

export const memoryMutationLayer = Layer.mergeAll(
  writeCharacterMemory,
  writeOutfitMemory,
  documentLayer,
)

export const memoryChanges = Effect.gen(function* () {
  const state = yield* Projection
  const local = yield* Local
  return Stream.mergeAll(
    [
      Stream.make(undefined),
      Stream.as(SubscriptionRef.changes(state.presence), undefined),
      Stream.as(state.outfits.changes, undefined),
      Stream.as(local.seedChanges, undefined),
    ],
    { concurrency: "unbounded", bufferSize: 1 },
  )
})

/** Persistent structured reads always apply the durable journal first. */
const readCharacterPersistent = ReadCharacter.toLayer(
  Effect.gen(function* () {
    const projection = yield* CharacterProjection.get
    const local = yield* Local
    return () =>
      Effect.gen(function* () {
        const rows = yield* projection.all.pipe(Effect.orDie)
        const seed = yield* SubscriptionRef.get(local.seed)
        return characterFrom(characterPresenceOf(rows), seed)
      })
  }),
)

const readCharacterInitializedPersistent = ReadCharacterInitialized.toLayer(
  Effect.gen(function* () {
    const projection = yield* CharacterProjection.get
    const local = yield* Local
    return () =>
      Effect.gen(function* () {
        const rows = yield* projection.all.pipe(Effect.orDie)
        const seed = yield* SubscriptionRef.get(local.seed)
        return (
          resolveCharacter(
            characterPresenceOf(rows),
            Option.getOrUndefined(seed),
          ).provenance !== "none"
        )
      })
  }),
)

const readOutfitPersistent = ReadOutfit.toLayer(
  Effect.gen(function* () {
    const projection = yield* CharacterProjection.get
    return ({ payload }) =>
      projection.all.pipe(
        Effect.orDie,
        Effect.map((rows) =>
          outfitsOf(rows).find(
            (outfit) => OutfitRow.keyOf(outfit) === OutfitRow.keyOf(payload),
          ),
        ),
      )
  }),
)

const listOutfitsPersistent = ListOutfits.toLayer(
  Effect.gen(function* () {
    const projection = yield* CharacterProjection.get
    return () =>
      projection.all.pipe(
        Effect.orDie,
        Effect.map((rows) => outfitsOf(rows)),
      )
  }),
)

export const persistentQueryLayer = Layer.mergeAll(
  readCharacterPersistent,
  readCharacterInitializedPersistent,
  readOutfitPersistent,
  listOutfitsPersistent,
)

export const persistentMutationLayer = Layer.mergeAll(
  WriteCharacter.toLayer(Mutation.journalOnlyHandler(CharacterRow)),
  WriteOutfit.toLayer(Mutation.journalOnlyHandler(OutfitRow)),
  documentLayer,
)

export const persistentChanges = Effect.gen(function* () {
  const projection = yield* CharacterProjection.get
  const local = yield* Local
  return Stream.mergeAll(
    [projection.changes, Stream.as(local.seedChanges, undefined)],
    { concurrency: "unbounded", bufferSize: 1 },
  )
})
