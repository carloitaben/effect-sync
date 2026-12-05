import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import type * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import {
  type Character as CharacterType,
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
import { characterForBootstrap } from "../directory/Client.ts"
import * as DirectoryRuntime from "../directory/Runtime.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as ReplicaAtom from "../replication/ReplicaAtom.ts"
import type { ReplicaLeaseError } from "../replication/ReplicaPlatform.ts"
import * as CharacterReplica from "./CharacterReplica.ts"

class CharacterActivation extends Context.Service<
  CharacterActivation,
  { readonly close: Effect.Effect<void> }
>()("CharacterRuntime/Activation") {}

/**
 * Builds a layer in a forked child scope that closes it once, including a
 * partial build when the layer fails.
 */
const closeableLayerBuild = <A, E, R>(
  layer: Layer.Layer<A, E, R>,
  memoMap: Layer.MemoMap,
  parent: Scope.Scope,
): Effect.Effect<
  { readonly context: Context.Context<A>; readonly close: Effect.Effect<void> },
  E,
  R
> =>
  Effect.gen(function* () {
    const scope = yield* Scope.fork(parent)
    const context = yield* Layer.buildWithMemoMap(layer, memoMap, scope).pipe(
      Effect.onExit((exit) =>
        Exit.isFailure(exit) ? Scope.close(scope, exit) : Effect.void,
      ),
    )
    let closed = false
    return {
      context,
      close: Effect.suspend(() => {
        if (closed) return Effect.void
        closed = true
        return Scope.close(scope, Exit.void)
      }),
    }
  })

const activationLayer = <E>(
  owner: Layer.Layer<BrowserReplica.Owner, E>,
  characterId: string,
  gateOnPendingAccess: boolean,
) => {
  const character = CharacterReplica.layer(
    CharacterReplica.owner(owner, characterId, { gateOnPendingAccess }),
    characterId,
  )
  return Layer.fromBuild((memoMap, parent) =>
    Effect.gen(function* () {
      const activation = yield* closeableLayerBuild(character, memoMap, parent)
      let closed = false
      const close = Effect.suspend(() => {
        if (closed) return Effect.void
        closed = true
        return activation.close
      })
      const ensureOpen = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
        Effect.suspend(() =>
          closed
            ? Effect.die(new Error("Character activation is closed"))
            : effect,
        )
      const service = Context.get(activation.context, BrowserReplica.Service)
      const guarded = BrowserReplica.Service.of({
        query: (operation, payload) =>
          ensureOpen(service.query(operation, payload)),
        space: (spaceId) =>
          Effect.map(service.space(spaceId), (space) => ({
            ...space,
            query: (operation, payload) =>
              ensureOpen(space.query(operation, payload)),
            mutate: (operation, payload) =>
              ensureOpen(space.mutate(operation, payload)),
          })),
      })
      return Context.add(
        Context.add(activation.context, BrowserReplica.Service, guarded),
        CharacterActivation,
        { close },
      )
    }),
  )
}

const makeGraph = <E>(
  owner: Layer.Layer<BrowserReplica.Owner, E>,
  characterId: string,
  viewOwner: () => Atom.Atom<unknown>,
  gateOnPendingAccess: boolean,
) =>
  ReplicaAtom.make(activationLayer(owner, characterId, gateOnPendingAccess), {
    owner: viewOwner,
  })

/** A separately closeable layer builder for tests and activation seams. */
export const acquireCharacterLayer = <A, E, R>(
  layer: Layer.Layer<A, E, R>,
  options?: { readonly memoMap?: Layer.MemoMap },
): Effect.Effect<
  { readonly context: Context.Context<A>; readonly close: Effect.Effect<void> },
  E,
  R | Scope.Scope
> =>
  Effect.gen(function* () {
    const parent = yield* Scope.Scope
    const memoMap = options?.memoMap ?? (yield* Layer.makeMemoMap)
    return yield* closeableLayerBuild(layer, memoMap, parent)
  })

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
    readonly onActivation?: (
      registry: AtomRegistry.AtomRegistry,
      replica: {
        readonly closeActivation: Effect.Effect<void>
        readonly assertCurrent: Effect.Effect<void, ReplicaLeaseError>
      },
    ) => Effect.Effect<void>
    readonly onDeactivation?: (
      registry: AtomRegistry.AtomRegistry,
      replica: {
        readonly closeActivation: Effect.Effect<void>
        readonly assertCurrent: Effect.Effect<void, ReplicaLeaseError>
      },
    ) => Effect.Effect<void>
    readonly onResolvedAccess?: (
      registry: AtomRegistry.AtomRegistry,
      access: DirectoryRuntime.ResolvedEditorAccess,
      replica: {
        /** Clear this replica's manual offline marker; a rebuild opens online. */
        readonly resumeOnline: Effect.Effect<void>
      },
    ) => Effect.Effect<void>
    /** Another tab advanced this journal's generation; rebuild this activation. */
    readonly onStale?: (
      registry: AtomRegistry.AtomRegistry,
    ) => Effect.Effect<void>
    /** Wait for resolved access before uploading a pending journal. */
    readonly gateOnPendingAccess?: boolean
  },
) => {
  const { characterId } = config
  const graph = makeGraph(
    options.owner,
    characterId,
    (): Atom.Atom<unknown> => replica,
    options.gateOnPendingAccess === true,
  )
  const views = makeViews(graph, characterId)
  const replica = graph.runtime
    .atom((get) =>
      Effect.gen(function* () {
        const instance = yield* make(config, views)
        const local = yield* CharacterReplica.Local
        const activation = yield* CharacterActivation
        const registry = yield* AtomRegistry.AtomRegistry
        const binding = yield* DirectoryRuntime.observeActiveCharacter({
          replica: instance,
          characterId,
          onResolvedAccess: (access) =>
            options.onResolvedAccess?.(registry, access, instance) ??
            Effect.void,
          authority: get.stream(options.authority),
          directories: get.stream(options.directory),
        })
        yield* Effect.forkScoped(
          Effect.gen(function* () {
            const directory = yield* get.result(options.directory)
            // A rebuilt activation may start after the snapshot that names this
            // character was already accepted, so read the current state before
            // waiting for changes. Keep waiting until the character is known:
            // access may be restored only after this activation opened.
            yield* Stream.concat(
              Stream.fromEffect(SubscriptionRef.get(directory.service.state)),
              SubscriptionRef.changes(directory.service.state),
            ).pipe(
              Stream.filter((state) => state.snapshotKnown),
              Stream.tap((state) => {
                const character = characterForBootstrap(state, characterId)
                return character == null
                  ? Effect.void
                  : local
                      .bootstrapIfUninitialized(character)
                      .pipe(Effect.asVoid)
              }),
              Stream.map((state) => characterForBootstrap(state, characterId)),
              Stream.filter(
                (character): character is CharacterType => character != null,
              ),
              Stream.take(1),
              Stream.runDrain,
            )
          }),
        )
        if (options.onStale !== undefined) {
          const onStale = options.onStale
          yield* Effect.forkScoped(
            Effect.forever(
              Effect.sleep("1 second").pipe(
                Effect.andThen(instance.assertCurrent),
              ),
            ).pipe(
              Effect.catchCauseIf(
                (cause) => !Cause.hasInterrupts(cause),
                () => onStale(registry),
              ),
              Effect.asVoid,
            ),
          )
        }
        const result = {
          ...instance,
          closeActivation: activation.close,
          editorAccess: Atom.subscriptionRef(binding.access),
        }
        if (options.onActivation !== undefined) {
          yield* options.onActivation(registry, result)
          yield* Effect.addFinalizer(
            () => options.onDeactivation?.(registry, result) ?? Effect.void,
          )
        }
        return result
      }),
    )
    .pipe(Atom.withServerValueInitial)
  return replica
}
