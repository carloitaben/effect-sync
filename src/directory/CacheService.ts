import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as PubSub from "effect/PubSub"
import * as Stream from "effect/Stream"
import type { CharacterPresence } from "../character/CharacterProjection.ts"
import {
  type DirectoryCache,
  type DirectoryCacheError,
  type DirectoryCacheModel,
  type SnapshotRequest,
} from "./Cache.ts"
import type { DirectorySnapshot } from "./Directory.ts"

/**
 * Account-scoped runtime around the C1 cache repository. The cache value is one
 * repository instance; the streams announce committed models and storage
 * failures only after a transaction, so an outside writer (for example the
 * active-character local write) can refresh a mounted directory view without a
 * second state store.
 *
 * This is a private capability passed explicitly by the account composition
 * root; it is not an ambient singleton and holds no journal, KV, or network.
 */
export interface DirectoryCacheServiceShape {
  /** Committed durable models, published after the write transaction. */
  readonly changes: Stream.Stream<DirectoryCacheModel>
  /** Visible write failures; a failed write never becomes an empty cache. */
  readonly failures: Stream.Stream<DirectoryCacheError>
  readonly load: Effect.Effect<DirectoryCacheModel, DirectoryCacheError>
  readonly beginSnapshot: Effect.Effect<SnapshotRequest, DirectoryCacheError>
  readonly commitSnapshot: (
    request: SnapshotRequest,
    snapshot: DirectorySnapshot,
  ) => Effect.Effect<DirectoryCacheModel, DirectoryCacheError>
  readonly recordLocalProjection: (
    characterId: string,
    presence: CharacterPresence | undefined,
    pendingScalar: boolean,
  ) => Effect.Effect<DirectoryCacheModel, DirectoryCacheError>
}

export class DirectoryCacheService extends Context.Service<
  DirectoryCacheService,
  DirectoryCacheServiceShape
>()("Directory/CacheService") {}

export const makeDirectoryCacheService = (
  cache: DirectoryCache,
): Effect.Effect<DirectoryCacheServiceShape> =>
  Effect.gen(function* () {
    const changes = yield* PubSub.unbounded<DirectoryCacheModel>()
    const failures = yield* PubSub.unbounded<DirectoryCacheError>()
    const announce = (
      effect: Effect.Effect<DirectoryCacheModel, DirectoryCacheError>,
    ) =>
      effect.pipe(
        Effect.tap((model) => PubSub.publish(changes, model)),
        Effect.tapError((error) => PubSub.publish(failures, error)),
      )
    return {
      changes: Stream.fromPubSub(changes),
      failures: Stream.fromPubSub(failures),
      load: cache.load,
      beginSnapshot: cache.beginSnapshot,
      commitSnapshot: (request, snapshot) =>
        announce(cache.commitSnapshot(request, snapshot)),
      recordLocalProjection: (characterId, presence, pendingScalar) =>
        announce(
          cache.recordLocalProjection(characterId, presence, pendingScalar),
        ),
    }
  })
