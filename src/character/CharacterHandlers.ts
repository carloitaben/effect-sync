import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventRow } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Semaphore from "effect/Semaphore"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as Y from "yjs"
import { makeMapProjection } from "../replication/RowProjection.ts"
import * as Bridge from "../sync/YjsEventLogBridge.ts"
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
import type { Outfit } from "./Outfit.ts"

const makeProjection = Effect.gen(function* () {
  return {
    character: yield* SubscriptionRef.make(Option.none<Character>()),
    initialization: yield* SubscriptionRef.make<
      "uninitialized" | "journal" | "bootstrap"
    >("uninitialized"),
    initializationLock: yield* Semaphore.make(1),
    outfits: yield* makeMapProjection<Outfit, string>(OutfitRow.keyOf),
    doc: new Y.Doc(),
    scalarCommits: yield* SubscriptionRef.make(0),
  }
})

/** Internal mutable projection; only the query handlers and scoped bridge expose views. */
export class Projection extends Context.Service<
  Projection,
  Effect.Success<typeof makeProjection>
>()("CharacterReplica/Projection") {}

export const projectionLayer = Layer.effect(Projection, makeProjection)

const readCharacter = ReadCharacter.toLayer(
  Effect.map(Projection, (state) => () => SubscriptionRef.get(state.character)),
)

const readCharacterInitialized = ReadCharacterInitialized.toLayer(
  Effect.map(
    Projection,
    (state) => () =>
      Effect.map(
        SubscriptionRef.get(state.initialization),
        (source) => source !== "uninitialized",
      ),
  ),
)

const readOutfit = ReadOutfit.toLayer(
  Effect.map(
    Projection,
    (state) =>
      ({ payload }) =>
        state.outfits.get(OutfitRow.keyOf(payload)),
  ),
)

const listOutfits = ListOutfits.toLayer(
  Effect.map(Projection, (state) => () => state.outfits.all),
)

export const queryLayer = Layer.mergeAll(
  readCharacter,
  readCharacterInitialized,
  readOutfit,
  listOutfits,
)

export const mutationLayer = Layer.mergeAll(
  WriteCharacter.toLayer(
    Effect.map(Projection, (state) => {
      const apply = EventRow.handler(CharacterRow, {
        set: (row) => SubscriptionRef.set(state.character, Option.some(row)),
        patch: (_id, fields) =>
          SubscriptionRef.update(
            state.character,
            Option.map((row) => ({ ...row, ...fields })),
          ),
        remove: () => SubscriptionRef.set(state.character, Option.none()),
      })
      return (input) =>
        state.initializationLock.withPermit(
          Effect.uninterruptible(
            apply(input).pipe(
              Effect.tap(() =>
                SubscriptionRef.update(state.initialization, (source) =>
                  source === "uninitialized" ? "journal" : source,
                ),
              ),
            ),
          ),
        )
    }),
  ),
  WriteOutfit.toLayer(
    Effect.map(Projection, ({ outfits }) => {
      const apply = EventRow.handler(OutfitRow, {
        set: outfits.set,
        patch: (key, fields) => outfits.patch(OutfitRow.keyOf(key), fields),
        remove: (key) => outfits.remove(OutfitRow.keyOf(key)),
      })
      return (input) => apply(input)
    }),
  ),
  UpdateCharacterDocument.toLayer(
    Effect.map(
      Projection,
      (state) =>
        ({ payload }) =>
          Effect.sync(() => Bridge.applyFromLog(state.doc, payload.update)),
    ),
  ),
)
