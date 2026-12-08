import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import type { DirectoryCacheService } from "../directory/CacheService.ts"
import { bootstrapCandidate } from "../directory/Client.ts"
import * as DirectoryRuntime from "../directory/Runtime.ts"
import type { AccountProjection } from "../replication/browser/AccountProjection.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as ReplicaAtom from "../replication/ReplicaAtom.ts"
import {
  type Character,
  CharacterDefinition,
  ListOutfits,
  OutfitRow,
  ReadCharacter,
  ReadCharacterInitialized,
  ReadOutfit,
  storeIdFor,
  WriteCharacter,
  WriteOutfit,
} from "./Character.ts"
import { CharacterProjectionVersion } from "./CharacterProjection.ts"
import { CharacterProjectionRuntime } from "./CharacterProjectionRuntime.ts"
import * as CharacterReplica from "./CharacterReplica.ts"
import type { Outfit } from "./Outfit.ts"

const makeGraph = <E, CE>(
  owner: Layer.Layer<BrowserReplica.Owner, E>,
  characterId: string,
  viewOwner: () => Atom.Atom<unknown>,
  cache: Layer.Layer<DirectoryCacheService, CE, never>,
  projection: Layer.Layer<
    AccountProjection<typeof CharacterProjectionVersion>,
    never,
    never
  >,
) =>
  ReplicaAtom.make(
    CharacterReplica.layer(
      CharacterReplica.owner(owner, characterId),
      characterId,
    ).pipe(Layer.provide(cache), Layer.provide(projection)),
    { owner: viewOwner },
  )

const makeViews = <E, CE>(
  graph: ReturnType<typeof makeGraph<E, CE>>,
  characterId: string,
) => {
  const bound = graph.bind(storeIdFor(characterId), CharacterDefinition)
  return {
    character: bound.query(ReadCharacter)(undefined),
    characterInitialized: bound.query(ReadCharacterInitialized)(undefined),
    outfits: bound
      .query(ListOutfits)(undefined)
      .pipe(
        Atom.map(
          AsyncResult.map(
            (rows) => new Map(rows.map((row) => [OutfitRow.keyOf(row), row])),
          ),
        ),
      ),
    outfit: Atom.family((id: Outfit["id"]) =>
      bound.query(ReadOutfit)({ characterId, id }),
    ),
    docStats: graph.view(
      graph.runtime.atom(
        Stream.unwrap(
          Effect.map(CharacterReplica.Local, (local) => local.docStatsChanges),
        ),
      ),
    ),
    sync: graph.view(
      graph.runtime.atom(
        Stream.unwrap(
          Effect.map(
            BrowserReplica.Controls,
            (controls) => controls.syncChanges,
          ),
        ),
      ),
    ),
    debug: graph.view(
      graph.runtime.atom(
        Stream.unwrap(
          Effect.map(
            BrowserReplica.Controls,
            (controls) => controls.diagnosticChanges,
          ),
        ),
      ),
    ),
    writeCharacter: bound.mutation(WriteCharacter, () =>
      CharacterReplica.Local.use((local) => local.recordScalarCommit),
    ),
    writeOutfit: bound.mutation(WriteOutfit),
    /** Local derived-row rebuild; never a journal mutation or document reset. */
    rebuildProjection: graph.runtime.fn<void>()(() =>
      CharacterProjectionRuntime.use((runtime) => runtime.rebuild).pipe(
        Effect.asVoid,
      ),
    ),
  }
}

const make = <E, CE>(
  config: CharacterReplica.ReplicaConfig,
  views: ReturnType<typeof makeViews<E, CE>>,
) =>
  Effect.gen(function* () {
    const controls = yield* BrowserReplica.Controls
    const local = yield* CharacterReplica.Local
    return {
      ...controls,
      ...views,
      config,
      doc: local.doc,
      docStatsChanges: local.docStatsChanges,
      scalarCommits: local.scalarCommits,
      scalarCommitChanges: local.scalarCommitChanges,
      readPresence: local.readPresence,
      readPersistedPresence: local.readPersistedPresence,
    }
  })

export type CharacterRuntime = Effect.Success<ReturnType<typeof make>>

export const makeAtom = <E, DE, CE>(
  config: CharacterReplica.ReplicaConfig,
  options: {
    readonly owner: Layer.Layer<BrowserReplica.Owner, E>
    readonly cache: Layer.Layer<DirectoryCacheService, CE, never>
    readonly projection: Layer.Layer<
      AccountProjection<typeof CharacterProjectionVersion>,
      never,
      never
    >
    readonly directory: Atom.Atom<
      AsyncResult.AsyncResult<DirectoryRuntime.DirectoryRuntime, DE>
    >
    readonly authority: Atom.Atom<
      Option.Option<DirectoryRuntime.EditorAuthority>
    >
  },
) => {
  const { characterId } = config
  const graph = makeGraph(
    options.owner,
    characterId,
    (): Atom.Atom<unknown> => replica,
    options.cache,
    options.projection,
  )
  const views = makeViews(graph, characterId)
  const replica = graph.runtime
    .atom((get) =>
      Effect.gen(function* () {
        const instance = yield* make(config, views)
        const local = yield* CharacterReplica.Local
        const binding = yield* DirectoryRuntime.observeActiveCharacter({
          replica: instance,
          characterId,
          authority: get.stream(options.authority),
          directories: get.stream(options.directory),
        })
        // Keep the trusted directory candidate, but re-drive the seed while it
        // is still None. A refused seed (for example a corrupt projection read
        // before an explicit rebuild) is retried only on legitimate wakes:
        // directory candidate changes or a structured projection commit/session
        // change. No polling, sleep, reload, or automatic rebuild. The candidate
        // is not cleared when a later snapshot prunes the character, so a stale
        // seed after revocation is display-only: it is never journal authority
        // or an auth grant, and editor writes still gate on `editorAccess`.
        const candidate = yield* SubscriptionRef.make<Option.Option<Character>>(
          Option.none(),
        )
        yield* Effect.forkScoped(
          get.stream(options.directory).pipe(
            Stream.filter(AsyncResult.isSuccess),
            Stream.switchMap((result) =>
              SubscriptionRef.changes(result.value.service.state).pipe(
                Stream.filter((state) => state.snapshotKnown),
                Stream.mapEffect((state) => {
                  const chosen = bootstrapCandidate(state, characterId)
                  const seed = chosen.display ?? chosen.snapshot
                  return seed == null
                    ? Effect.void
                    : SubscriptionRef.set(candidate, Option.some(seed))
                }),
              ),
            ),
            Stream.runDrain,
          ),
        )
        yield* Effect.forkScoped(
          Effect.gen(function* () {
            // Stop after the first accepted or legitimately refused seed. Only
            // a failed read keeps this retryable; a base/removal refusal is
            // final and must not turn directory changes into repeated reads.
            let needSeed = true
            yield* Stream.merge(
              SubscriptionRef.changes(candidate).pipe(
                Stream.map(() => undefined),
              ),
              local.projectionChanges,
            ).pipe(
              Stream.runForEach(() =>
                Effect.gen(function* () {
                  if (!needSeed) return
                  const seed = yield* SubscriptionRef.get(local.seed)
                  if (Option.isSome(seed)) {
                    needSeed = false
                    return
                  }
                  const trusted = yield* SubscriptionRef.get(candidate)
                  if (Option.isNone(trusted)) return
                  const result = yield* local.bootstrap(trusted.value)
                  if (result !== "unavailable") needSeed = false
                }),
              ),
            )
          }),
        )
        return {
          ...instance,
          editorAccess: Atom.subscriptionRef(binding.access),
        }
      }),
    )
    .pipe(Atom.withServerValueInitial)
  return replica
}
