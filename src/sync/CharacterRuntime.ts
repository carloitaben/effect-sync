import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Atom from "effect/reactivity/Atom"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import type { Character } from "../character/Character.ts"
import { CharacterRow, OutfitRow } from "../character/Character.ts"
import type { Outfit } from "../character/Outfit.ts"
import * as DirectoryRuntime from "../directory/Runtime.ts"
import type * as Replica from "../replication/Replica.ts"
import * as CharacterReplica from "./CharacterReplica.ts"
import type {
  AccountKey,
  AccountRuntime,
  ReplicaKey,
} from "./ReplicaRuntime.ts"

type OpenedCharacter = Replica.ReplicaHandle<
  CharacterReplica.ReplicaConfig,
  typeof CharacterReplica.definition.descriptor.events,
  | CharacterReplica.CharacterReplicaService
  | CharacterReplica.CharacterReplicaBootstrap,
  never,
  | import("effect/eventlog").EventLog.EventLog
  | import("effect/eventlog").EventLog.Registry
>

type CharacterViews<E> = {
  readonly character: Atom.Atom<
    AsyncResult.AsyncResult<
      Option.Option<Character>,
      E | Cause.NoSuchElementError
    >
  >
  readonly characterInitialized: Atom.Atom<
    AsyncResult.AsyncResult<boolean, E | Cause.NoSuchElementError>
  >
  readonly outfits: Atom.Atom<
    AsyncResult.AsyncResult<
      ReadonlyMap<string, Outfit>,
      E | Cause.NoSuchElementError
    >
  >
  readonly docStats: Atom.Atom<
    AsyncResult.AsyncResult<
      import("./YjsEventLogBridge.ts").BridgeStats,
      E | Cause.NoSuchElementError
    >
  >
  readonly sync: Atom.Atom<
    AsyncResult.AsyncResult<
      CharacterReplica.SyncState,
      E | Cause.NoSuchElementError
    >
  >
  readonly debug: Atom.Atom<
    AsyncResult.AsyncResult<
      CharacterReplica.DebugState,
      E | Cause.NoSuchElementError
    >
  >
}

const byOutfitId = (outfits: ReadonlyArray<Outfit>) =>
  new Map(
    outfits.map((outfit) => [
      JSON.stringify([outfit.characterId, outfit.id]),
      outfit,
    ]),
  )

export const make = <OpenError>(
  config: CharacterReplica.ReplicaConfig,
  opened: OpenedCharacter,
  service: CharacterReplica.CharacterProjection,
  views: CharacterViews<OpenError>,
) =>
  Effect.gen(function* () {
    const scalarCommits = yield* SubscriptionRef.make(0)
    const write = opened.client
    return {
      ...views,
      config,
      doc: service.doc,
      scalarCommits: SubscriptionRef.get(scalarCommits),
      scalarCommitChanges: SubscriptionRef.changes(scalarCommits),
      syncChanges: SubscriptionRef.changes(opened.sync),
      storeId: opened.storeId,
      identity: opened.identity,
      connect: opened.connect,
      disconnect: opened.disconnect,
      setAccessAllowed: opened.setAccessAllowed,
      countPending: opened.countPending,
      patch: (fields: Partial<Omit<Character, "id">>) =>
        Effect.tap(write(CharacterRow.patch(config.characterId, fields)), () =>
          SubscriptionRef.update(scalarCommits, (count) => count + 1),
        ),
      setOutfit: (outfit: Outfit) => write(OutfitRow.set(outfit)),
      patchOutfit: (
        id: Outfit["id"],
        fields: Partial<Omit<Outfit, "id" | "characterId">>,
      ) =>
        write(OutfitRow.patch({ characterId: config.characterId, id }, fields)),
      removeOutfit: (id: Outfit["id"]) =>
        write(OutfitRow.remove({ characterId: config.characterId, id })),
    }
  })

export type CharacterRuntime = Effect.Success<ReturnType<typeof make>>

export const makeAtoms = <OpenError, DirectoryError>(options: {
  readonly runtimeFor: (account: AccountKey) => Atom.AtomRuntime<AccountRuntime>
  readonly decodeReplicaKey: (rawKey: string) => ReplicaKey
  readonly characterInstance: (
    account: AccountKey,
    characterId: string,
  ) => Atom.Atom<AsyncResult.AsyncResult<OpenedCharacter, OpenError>>
  readonly directory: (
    account: AccountKey,
  ) => Atom.Atom<
    AsyncResult.AsyncResult<DirectoryRuntime.DirectoryRuntime, DirectoryError>
  >
  readonly authority: (
    rawKey: string,
  ) => Atom.Atom<Option.Option<DirectoryRuntime.EditorAuthority>>
}) => {
  const project = <A>(
    key: ReplicaKey,
    stream: (
      opened: OpenedCharacter,
      service: CharacterReplica.CharacterProjection,
    ) => Stream.Stream<A>,
  ) => {
    const opened = options.characterInstance(
      { serverUrl: key.serverUrl, userId: key.userId },
      key.characterId,
    )
    return options
      .runtimeFor({
        serverUrl: key.serverUrl,
        userId: key.userId,
      })
      .atom((get) =>
        Stream.unwrap(
          get
            .result(opened)
            .pipe(
              Effect.map((instance) =>
                stream(
                  instance,
                  Context.get(
                    instance.context,
                    CharacterReplica.CharacterReplicaService,
                  ),
                ),
              ),
            ),
        ),
      )
  }

  const characterView = Atom.family((rawKey: string) => {
    const key = options.decodeReplicaKey(rawKey)
    return project(key, (_opened, service) =>
      Stream.concat(
        Stream.fromEffect(service.character),
        service.characterChanges,
      ),
    )
  })
  const initializedView = Atom.family((rawKey: string) => {
    const key = options.decodeReplicaKey(rawKey)
    return project(key, (_opened, service) =>
      Stream.concat(
        Stream.fromEffect(service.characterInitialized),
        service.characterInitializedChanges,
      ),
    )
  })
  const outfitsView = Atom.family((rawKey: string) => {
    const key = options.decodeReplicaKey(rawKey)
    return project(key, (_opened, service) =>
      Stream.concat(
        Stream.fromEffect(service.outfit.all).pipe(Stream.map(byOutfitId)),
        service.outfit.changes.pipe(Stream.map(byOutfitId)),
      ),
    )
  })
  const docStatsView = Atom.family((rawKey: string) => {
    const key = options.decodeReplicaKey(rawKey)
    return project(key, (_opened, service) =>
      Stream.concat(
        Stream.fromEffect(service.docStats),
        service.docStatsChanges,
      ),
    )
  })
  const syncView = Atom.family((rawKey: string) => {
    const key = options.decodeReplicaKey(rawKey)
    return project(key, (opened) =>
      Stream.concat(
        Stream.fromEffect(SubscriptionRef.get(opened.sync)),
        SubscriptionRef.changes(opened.sync),
      ),
    )
  })
  const debugView = Atom.family((rawKey: string) => {
    const key = options.decodeReplicaKey(rawKey)
    return project(key, (opened) =>
      Stream.concat(
        Stream.fromEffect(SubscriptionRef.get(opened.diagnostics)),
        SubscriptionRef.changes(opened.diagnostics),
      ),
    )
  })

  const characterReplica = Atom.family((rawKey: string) => {
    const key = options.decodeReplicaKey(rawKey)
    const query = {
      character: characterView(rawKey),
      characterInitialized: initializedView(rawKey),
      outfits: outfitsView(rawKey),
      docStats: docStatsView(rawKey),
      sync: syncView(rawKey),
      debug: debugView(rawKey),
    }
    return options
      .runtimeFor({
        serverUrl: key.serverUrl,
        userId: key.userId,
      })
      .atom((get) =>
        Effect.gen(function* () {
          const opened = yield* get.result(
            options.characterInstance(
              { serverUrl: key.serverUrl, userId: key.userId },
              key.characterId,
            ),
          )
          const service = Context.get(
            opened.context,
            CharacterReplica.CharacterReplicaService,
          )
          const bootstrap = Context.get(
            opened.context,
            CharacterReplica.CharacterReplicaBootstrap,
          )
          const replica = yield* make(
            { userId: key.userId, characterId: key.characterId },
            opened,
            service,
            query,
          )
          const binding = yield* DirectoryRuntime.observeActiveCharacter({
            replica,
            characterId: key.characterId,
            authority: get.stream(options.authority(rawKey)),
            directories: get.stream(
              options.directory({
                serverUrl: key.serverUrl,
                userId: key.userId,
              }),
            ),
          })
          yield* Effect.forkScoped(
            Effect.gen(function* () {
              const directory = yield* get.result(
                options.directory({
                  serverUrl: key.serverUrl,
                  userId: key.userId,
                }),
              )
              yield* SubscriptionRef.changes(directory.service.state).pipe(
                Stream.filter((state) => state.snapshotKnown),
                Stream.take(1),
                Stream.runForEach((state) => {
                  const overlay = state.overlays.find(
                    (candidate) => candidate.id === key.characterId,
                  )
                  const hasLocalProjection =
                    overlay !== undefined &&
                    (overlay.pending ||
                      overlay.awaitingCanonicalRevision !== null)
                  const snapshotRow = state.snapshotRows.find(
                    (candidate) => candidate.id === key.characterId,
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
                  if (character == null) return Effect.void
                  return bootstrap
                    .bootstrapIfUninitialized(character)
                    .pipe(Effect.asVoid)
                }),
              )
            }),
          )
          return {
            ...replica,
            editorAccess: Atom.subscriptionRef(binding.access),
          }
        }),
      )
      .pipe(Atom.withServerValueInitial)
  })

  const editorAccess = Atom.family((rawKey: string) =>
    Atom.make((get) => {
      const result = get(characterReplica(rawKey))
      return AsyncResult.isSuccess(result)
        ? get(result.value.editorAccess)
        : Option.none()
    }),
  )

  return { characterReplica, editorAccess }
}
