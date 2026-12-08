import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Scope from "effect/Scope"
import { CharacterRow } from "../character/Character.ts"
import {
  decodeRemoteId,
  inspectPendingEntries,
} from "../replication/JournalReplay.ts"
import { resolveReplicaAddress } from "../replication/ReplicaPlatform.ts"
import * as BrowserPlatform from "../sync/BrowserPlatform.ts"
import {
  journalDatabase,
  readExistingIdentity,
} from "../sync/CharacterReplica.ts"

export type LocalProjectionPlatform = {
  readonly persistent: Layer.Layer<KeyValueStore.KeyValueStore>
  readonly journal: (
    database: string,
  ) => Layer.Layer<EventJournal.EventJournal, unknown>
}

export class LocalProjectionError extends Data.TaggedError(
  "LocalProjectionError",
)<{
  readonly operation: "remote-id" | "journal"
  readonly cause: unknown
}> {}

const hasScalarEntry = (entries: ReadonlyArray<EventJournal.Entry>) =>
  entries.some((entry) => entry.event === CharacterRow.tag)

/**
 * Upload status for the character's scalar row entries. Reading pending entries
 * with the existing sentinel preserves remote-ack/entry identities; the native
 * checkpoint is never advanced. This is the active-character inspection only;
 * the directory cache never calls it for inactive rows.
 */
const pendingScalarOf = (
  storage: KeyValueStore.KeyValueStore,
  remoteIdKey: string,
  journal: EventJournal.EventJournal["Service"],
  entries: ReadonlyArray<EventJournal.Entry>,
): Effect.Effect<
  boolean,
  LocalProjectionError | KeyValueStore.KeyValueStoreError
> =>
  Effect.gen(function* () {
    const storedRemoteId = yield* storage.get(remoteIdKey)
    if (storedRemoteId === undefined) return hasScalarEntry(entries)
    const remoteId = yield* decodeRemoteId(storedRemoteId).pipe(
      Effect.mapError(
        (cause) => new LocalProjectionError({ operation: "remote-id", cause }),
      ),
    )
    const uncommitted = yield* inspectPendingEntries(journal, remoteId).pipe(
      Effect.mapError(
        (cause) => new LocalProjectionError({ operation: "journal", cause }),
      ),
    )
    return hasScalarEntry(uncommitted)
  })

const openJournal = (
  options: { readonly serverUrl: string; readonly userId: string },
  platform: LocalProjectionPlatform,
  characterId: string,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.Scope
    const logicalDatabase = journalDatabase({
      userId: options.userId,
      characterId,
    })
    const address = resolveReplicaAddress(logicalDatabase, options)
    const journalContext = yield* Layer.buildWithScope(
      platform.journal(address.database),
      scope,
    ).pipe(
      Effect.mapError(
        (cause) => new LocalProjectionError({ operation: "journal", cause }),
      ),
    )
    return {
      address,
      journal: Context.get(journalContext, EventJournal.EventJournal),
    }
  })

/**
 * Active-character upload status only, without replaying the scalar projection.
 * The routine directory path uses the persisted character presence and calls
 * this solely to decide pending/awaiting display for the active character.
 */
export const makePendingScalarReader = (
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

    const read = Effect.fn("PendingScalarReader.read")(function* (
      characterId: string,
    ) {
      const identity = yield* readExistingIdentity(storage, options.userId)
      if (identity === undefined) return false
      return yield* Effect.scoped(
        Effect.gen(function* () {
          const opened = yield* openJournal(options, platform, characterId)
          const entries = yield* opened.journal.entries.pipe(
            Effect.mapError(
              (cause) =>
                new LocalProjectionError({ operation: "journal", cause }),
            ),
          )
          return yield* pendingScalarOf(
            storage,
            opened.address.remoteIdKey,
            opened.journal,
            entries,
          )
        }),
      )
    })

    return { read }
  })
