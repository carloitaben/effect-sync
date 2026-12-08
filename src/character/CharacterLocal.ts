import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import type { EventJournal } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Option from "effect/Option"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as Y from "yjs"
import type * as BrowserReplica from "../replication/BrowserReplica.ts"
import type * as Mutation from "../replication/Mutation.ts"
import type { ProjectionRuntimeFailure } from "../replication/projection/ProjectionRuntime.ts"
import type { Character } from "./Character.ts"
import type { CharacterPresence } from "./CharacterProjection.ts"
import * as Bridge from "./YjsEventLogBridge.ts"

type DocumentWriter = (
  update: Uint8Array,
) => Effect.Effect<
  void,
  | BrowserReplica.UnknownOperation
  | Mutation.ClientUnavailable
  | Mutation.ClientMutationNotDeclared
  | EventJournal.EventJournalError
>

/**
 * The live Yjs document, bridge, and the non-authoritative trusted bootstrap
 * seed belong to one local replica scope. The seed is never journal authority:
 * query composition ignores it for a journal base or removal.
 */
export const makeLocal = (options: {
  readonly write: DocumentWriter
  /** Structured projection commits/session wakes used to re-drive a refused seed. */
  readonly changes: Stream.Stream<void>
  /** Latest journal-derived presence; a failed read refuses a new seed. */
  readonly readPresence: Effect.Effect<
    CharacterPresence | undefined,
    ProjectionRuntimeFailure
  >
  /** Durable rows only; the active directory binding never re-applies a journal. */
  readonly readPersistedPresence: Effect.Effect<
    CharacterPresence | undefined,
    ProjectionRuntimeFailure
  >
  /**
   * Post-durable structured write: materialize, then mirror the current presence
   * and pending flag into the account directory cache before the local command
   * completes. A cache failure is visible but never fails the committed write.
   */
  readonly afterStructuredWrite: (operation: string) => Effect.Effect<void>
}) =>
  Effect.gen(function* () {
    const seed = yield* SubscriptionRef.make<Option.Option<Character>>(
      Option.none(),
    )
    const scalarCommits = yield* SubscriptionRef.make(0)
    // Serialize concurrent legitimate seed signals so a later signal cannot
    // overwrite the first chosen seed. Composition still lets a journal base or
    // removal win; this only makes seed-once atomic.
    const seedLock = yield* Semaphore.make(1)
    const doc = new Y.Doc()
    const bridge = yield* Bridge.make({ doc, write: options.write })
    /**
     * Record the trusted directory seed once. Composition with journal presence
     * decides whether it is used: a base wins and a removal always rejects it,
     * while absent/patch-only presence may use it. `unavailable` is the only
     * retryable outcome; a base/removal refusal is final.
     */
    const bootstrap = (character: Character) =>
      seedLock.withPermit(
        Effect.gen(function* () {
          const current = yield* SubscriptionRef.get(seed)
          if (Option.isSome(current)) return "already" as const
          const readPresence = Effect.exit(options.readPresence)
          const presence = yield* readPresence
          if (Exit.isFailure(presence)) return "unavailable" as const
          if (
            presence.value !== undefined &&
            (presence.value._tag === "base" ||
              presence.value._tag === "removed")
          )
            return "refused" as const
          yield* SubscriptionRef.set(seed, Option.some(character))
          return "accepted" as const
        }),
      )
    return {
      doc,
      docStats: SubscriptionRef.get(bridge.stats),
      docStatsChanges: SubscriptionRef.changes(bridge.stats),
      seed,
      seedChanges: SubscriptionRef.changes(seed),
      projectionChanges: options.changes,
      readPresence: options.readPresence,
      readPersistedPresence: options.readPersistedPresence,
      afterStructuredWrite: options.afterStructuredWrite,
      scalarCommits: SubscriptionRef.get(scalarCommits),
      scalarCommitChanges: SubscriptionRef.changes(scalarCommits),
      recordScalarCommit: SubscriptionRef.update(
        scalarCommits,
        (count) => count + 1,
      ),
      bootstrap,
      bootstrapIfUninitialized: (character: Character) =>
        Effect.map(bootstrap(character), (result) => result === "accepted"),
    } as const
  })

export class Local extends Context.Service<
  Local,
  Effect.Success<ReturnType<typeof makeLocal>>
>()("CharacterReplica/Local") {}
