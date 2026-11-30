import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import type { Character } from "../character/Character.ts"
import { CharacterRow } from "../character/Character.ts"
import { makeCharacterScalarProjector } from "../character/ScalarProjection.ts"
import * as BrowserPlatform from "../sync/BrowserPlatform.ts"
import {
  journalDatabase,
  readExistingIdentity,
  remoteIdKey,
} from "../sync/CharacterReplica.ts"

export type LocalProjection =
  | { readonly _tag: "NotCached" }
  | {
      readonly _tag: "Cached"
      readonly character: Option.Option<Character>
      readonly pendingScalar: boolean
    }

export type LocalProjectionPlatform = {
  readonly persistent: Layer.Layer<KeyValueStore.KeyValueStore>
  readonly journal: (
    database: string,
  ) => Layer.Layer<EventJournal.EventJournal, unknown>
}

export class LocalProjectionError extends Data.TaggedError(
  "LocalProjectionError",
)<{
  readonly operation: "remote-id" | "journal" | "projection"
  readonly cause: unknown
}> {}

class PendingScalarProbe extends Data.TaggedError("PendingScalarProbe")<{
  readonly pendingScalar: boolean
}> {}

const RemoteIdFromBase64 = Schema.Uint8ArrayFromBase64.pipe(
  Schema.decodeTo(EventJournal.RemoteId),
)

const hasScalarEntry = (entries: ReadonlyArray<EventJournal.Entry>) =>
  entries.some((entry) => entry.event === CharacterRow.tag)

/**
 * Reads a character's last-known local scalar projection and upload status.
 * Requires the caller's scope so native storage layers share its lifetime.
 */
export const makeLocalProjectionReader = (
  options: { readonly serverUrl: string; readonly userId: string },
  platform: LocalProjectionPlatform = BrowserPlatform.localProjection,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.Scope
    const storageContext = yield* Layer.buildWithScope(
      platform.persistent,
      scope,
    )
    const storage = Context.get(storageContext, KeyValueStore.KeyValueStore)

    const read = Effect.fn("LocalProjectionReader.read")(function* (
      characterId: string,
    ) {
      const identity = yield* readExistingIdentity(storage, options.userId)
      if (identity === undefined) return { _tag: "NotCached" } as const

      return yield* Effect.scoped(
        Effect.gen(function* () {
          const database = journalDatabase({
            userId: options.userId,
            characterId,
          })
          const journalContext = yield* Layer.buildWithScope(
            platform.journal(database),
            yield* Scope.Scope,
          ).pipe(
            Effect.mapError(
              (cause) =>
                new LocalProjectionError({ operation: "journal", cause }),
            ),
          )
          const journal = Context.get(journalContext, EventJournal.EventJournal)
          const entries = yield* journal.entries.pipe(
            Effect.mapError(
              (cause) =>
                new LocalProjectionError({ operation: "journal", cause }),
            ),
          )
          const storedRemoteId = yield* storage.get(remoteIdKey(database))
          let pendingScalar: boolean
          if (storedRemoteId === undefined) {
            pendingScalar = hasScalarEntry(entries)
          } else {
            const remoteId = yield* Schema.decodeUnknownEffect(
              RemoteIdFromBase64,
            )(storedRemoteId).pipe(
              Effect.mapError(
                (cause) =>
                  new LocalProjectionError({ operation: "remote-id", cause }),
              ),
            )
            const uncommitted = yield* journal
              .withRemoteUncommited(remoteId, (uncommittedEntries) =>
                Effect.fail(
                  new PendingScalarProbe({
                    pendingScalar: hasScalarEntry(uncommittedEntries),
                  }),
                ),
              )
              .pipe(
                Effect.catchTag("PendingScalarProbe", (probe) =>
                  Effect.succeed(Option.some(probe.pendingScalar)),
                ),
                Effect.mapError(
                  (cause) =>
                    new LocalProjectionError({ operation: "journal", cause }),
                ),
              )
            pendingScalar = Option.getOrElse(uncommitted, () => false)
          }

          const project = yield* makeCharacterScalarProjector(
            identity,
            characterId,
          ).pipe(
            Effect.mapError(
              (cause) =>
                new LocalProjectionError({ operation: "projection", cause }),
            ),
          )
          const character = yield* project(entries).pipe(
            Effect.mapError(
              (cause) =>
                new LocalProjectionError({ operation: "projection", cause }),
            ),
          )
          return { _tag: "Cached", character, pendingScalar } as const
        }),
      )
    })

    return { read }
  })
