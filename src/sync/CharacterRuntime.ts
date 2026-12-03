import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import type * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  ListOutfits,
  OutfitRow,
  ReadCharacter,
  ReadCharacterInitialized,
  ReadOutfit,
  storeIdFor,
  WriteCharacter,
  WriteOutfit,
} from "../character/Character.ts"
import type { Outfit } from "../character/Outfit.ts"
import * as DirectoryRuntime from "../directory/Runtime.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as ReplicaAtom from "../replication/ReplicaAtom.ts"
import * as CharacterReplica from "./CharacterReplica.ts"

const makeGraph = <E>(
  owner: Layer.Layer<BrowserReplica.Owner, E>,
  characterId: string,
  viewOwner: () => Atom.Atom<unknown>,
) =>
  ReplicaAtom.make(
    CharacterReplica.layer(
      CharacterReplica.owner(owner, characterId),
      characterId,
    ),
    { owner: viewOwner },
  )

const makeViews = <E>(
  graph: ReturnType<typeof makeGraph<E>>,
  characterId: string,
) => {
  const space = storeIdFor(characterId)
  const readOutfit = graph.query(space, ReadOutfit)
  return {
    character: graph.query(space, ReadCharacter)(undefined),
    characterInitialized: graph.query(
      space,
      ReadCharacterInitialized,
    )(undefined),
    outfits: graph
      .query(
        space,
        ListOutfits,
      )(undefined)
      .pipe(
        Atom.map(
          AsyncResult.map(
            (rows) => new Map(rows.map((row) => [OutfitRow.keyOf(row), row])),
          ),
        ),
      ),
    outfit: Atom.family((id: Outfit["id"]) => readOutfit({ characterId, id })),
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
    writeCharacter: graph.mutation(space, WriteCharacter, () =>
      CharacterReplica.Local.use((local) => local.recordScalarCommit),
    ),
    writeOutfit: graph.mutation(space, WriteOutfit),
  }
}

const make = <E>(
  config: CharacterReplica.ReplicaConfig,
  views: ReturnType<typeof makeViews<E>>,
) =>
  Effect.gen(function* () {
    const controls = yield* BrowserReplica.Controls
    const local = yield* CharacterReplica.Local
    return {
      ...controls,
      ...views,
      config,
      doc: local.doc,
      scalarCommits: local.scalarCommits,
      scalarCommitChanges: local.scalarCommitChanges,
    }
  })

export type CharacterRuntime = Effect.Success<ReturnType<typeof make>>

export const makeAtom = <E, DE>(
  config: CharacterReplica.ReplicaConfig,
  options: {
    readonly owner: Layer.Layer<BrowserReplica.Owner, E>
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
        yield* Effect.forkScoped(
          Effect.gen(function* () {
            const directory = yield* get.result(options.directory)
            yield* SubscriptionRef.changes(directory.service.state).pipe(
              Stream.filter((state) => state.snapshotKnown),
              Stream.take(1),
              Stream.runForEach((state) => {
                const overlay = state.overlays.find(
                  (candidate) => candidate.id === characterId,
                )
                const hasLocalProjection =
                  overlay !== undefined &&
                  (overlay.pending ||
                    overlay.awaitingCanonicalRevision !== null)
                const snapshotRow = state.snapshotRows.find(
                  (candidate) => candidate.id === characterId,
                )
                const character = hasLocalProjection
                  ? overlay.row
                  : snapshotRow === undefined
                    ? undefined
                    : {
                        id: snapshotRow.id,
                        name: snapshotRow.name,
                        species: snapshotRow.species,
                        status: snapshotRow.status,
                        isArchived: snapshotRow.isArchived,
                      }
                return character == null
                  ? Effect.void
                  : local
                      .bootstrapIfUninitialized(character)
                      .pipe(Effect.asVoid)
              }),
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
