import { useAtomValue } from "@effect/atom-react"
import { IndexedDb } from "@effect/platform-browser"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import { Atom } from "effect/reactivity"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { RpcClient } from "effect/rpc"
import * as Schema from "effect/Schema"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { BookmarkProjectionVersion } from "../bookmarks/BookmarkProjection.ts"
import {
  bookmarkStoreIdFor,
  BookmarksDefinition,
} from "../bookmarks/Bookmarks.ts"
import * as BookmarksReplica from "../bookmarks/BookmarksReplica.ts"
import * as BookmarksRuntime from "../bookmarks/BookmarksRuntime.ts"
import { CharacterProjectionVersion } from "../character/CharacterProjection.ts"
import * as CharacterRuntime from "../character/CharacterRuntime.ts"
import { makeDirectoryCache } from "../directory/Cache.ts"
import {
  DirectoryCacheService,
  makeDirectoryCacheService,
} from "../directory/CacheService.ts"
import * as DirectoryRuntime from "../directory/Runtime.ts"
import { PreferenceProjectionVersion } from "../preferences/PreferenceProjection.ts"
import { PreferenceProjectionRuntime } from "../preferences/PreferenceRuntime.ts"
import {
  preferenceStoreIdFor,
  PreferencesDefinition,
} from "../preferences/Preferences.ts"
import * as PreferencesReplica from "../preferences/PreferencesReplica.ts"
import {
  makeAccountProjection,
  ProjectionDatabase,
} from "../replication/browser/AccountProjection.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import type * as Mutation from "../replication/Mutation.ts"
import type * as Query from "../replication/Query.ts"
import * as ReplicaAtom from "../replication/ReplicaAtom.ts"
import {
  resolveReplicaAddress,
  type AccountReplicaPlatform,
} from "../replication/ReplicaPlatform.ts"
import {
  AppProjectionSchema,
  accountProjectionDatabase,
} from "./AppDatabase.ts"
import * as BrowserPlatform from "./BrowserPlatform.ts"

export const AccountKey = Schema.Struct({
  serverUrl: Schema.String,
  userId: Schema.String,
})
export type AccountKey = typeof AccountKey.Type

export const ReplicaKey = Schema.Struct({
  serverUrl: Schema.String,
  userId: Schema.String,
  characterId: Schema.String,
})
export type ReplicaKey = typeof ReplicaKey.Type

const AccountKeyJson = Schema.fromJsonString(AccountKey)
const ReplicaKeyJson = Schema.fromJsonString(ReplicaKey)
const encodeAccountKey = Schema.encodeSync(AccountKeyJson)
const decodeAccountKey = Schema.decodeSync(AccountKeyJson)
const encodeReplicaKey = Schema.encodeSync(ReplicaKeyJson)
const decodeReplicaKey = Schema.decodeSync(ReplicaKeyJson)

export const accountKey = (account: AccountKey): string =>
  encodeAccountKey(account)

export const replicaKey = (key: ReplicaKey): string => encodeReplicaKey(key)

export const accountJournalDatabase = (
  account: AccountKey,
  database: string,
): string => resolveReplicaAddress(database, account).database

const makeAccountRuntime = (
  rawKey: string,
  platformFor: (account: AccountKey) => AccountReplicaPlatform,
  indexedDb?: Layer.Layer<IndexedDb.IndexedDb>,
) =>
  Effect.gen(function* () {
    const account = decodeAccountKey(rawKey)
    const accountPlatform = platformFor(account)
    const resolveAddress = (database: string) =>
      resolveReplicaAddress(database, account)
    const transport = yield* SubscriptionRef.make<"connected" | "disconnected">(
      "disconnected",
    )
    const scope = yield* Effect.scope
    // One lazy owner per account runtime. Construction never opens IndexedDB;
    // the first persistent vertical read opens it. The native factory is
    // passed explicitly by the composition root, never auto-detected.
    const projection = yield* makeAccountProjection({
      database: accountProjectionDatabase({
        serverUrl: account.serverUrl,
        userId: account.userId,
      }),
      schema: AppProjectionSchema,
      ...(indexedDb === undefined ? {} : { indexedDb }),
    })
    // One durable directory cache repository per account runtime, sharing the
    // account projection owner. The runtime wrapper publishes committed models
    // and failures for the mounted directory view.
    const directoryCache = yield* makeDirectoryCacheService(
      makeDirectoryCache(projection, { userId: account.userId }),
    )
    const memoMap = yield* Layer.makeMemoMap
    const protocol = Layer.buildWithMemoMap(
      accountPlatform.protocol({
        onConnect: SubscriptionRef.set(transport, "connected"),
        onDisconnect: SubscriptionRef.set(transport, "disconnected"),
      }),
      memoMap,
      scope,
    ).pipe(Effect.map((context) => Context.get(context, RpcClient.Protocol)))
    const { protocol: _makeProtocol, remote, ...platform } = accountPlatform
    return {
      account,
      transport,
      protocol,
      projection,
      directoryCache,
      platform: {
        ...platform,
        resolveAddress,
        remote: (hooks: RpcClient.ConnectionHooks["Service"]) =>
          Layer.unwrap(
            Effect.map(protocol, (sharedProtocol) =>
              remote(hooks, sharedProtocol),
            ),
          ),
      },
    }
  })

/**
 * The immutable account a registry activation belongs to. It is read once from
 * the account atom key; nothing can change the account inside this scope. Its
 * protocol owns one physical socket; each store still owns its remote client.
 */
export class AccountRuntime extends Context.Service<
  AccountRuntime,
  Effect.Success<ReturnType<typeof makeAccountRuntime>>
>()("AppRuntime/AccountRuntime") {}

/**
 * Registers one definition-bound store graph for an account. The family keeps
 * a stable graph and bound surface while the runtime is reachable, so a second
 * lookup by another selector or command cannot build a second runtime for the
 * same account/store. The app still lists each vertical explicitly.
 */
const accountReplica = <
  Q extends Query.Any,
  M extends Mutation.Any,
  E,
  Services = never,
>(options: {
  readonly layer: (rawKey: string) => ReplicaAtom.ReplicaAtomLayer<E, Services>
  readonly spaceId: (account: AccountKey) => ReplicaAtom.SpaceId
  readonly definition: {
    readonly queries: ReadonlyArray<Q>
    readonly mutations: ReadonlyArray<M>
  }
}) => {
  const graph = ReplicaAtom.family((rawKey: string) =>
    ReplicaAtom.make(options.layer(rawKey)),
  )
  const bound = ReplicaAtom.family((rawKey: string) =>
    graph(rawKey).bind(
      options.spaceId(decodeAccountKey(rawKey)),
      options.definition,
    ),
  )
  return {
    graph,
    /** The stable definition-scoped surface for one account. */
    at: (account: AccountKey) => bound(accountKey(account)),
  }
}

/**
 * The platform seam is a parameter so tests can construct account runtimes
 * against the real browser platform shape. No browser API is touched while
 * defining an atom.
 */
export const makeReplicaAtoms = (
  platformFor: (account: AccountKey) => AccountReplicaPlatform,
  options?: { readonly indexedDb?: Layer.Layer<IndexedDb.IndexedDb> },
) => {
  const accountLayer = Atom.family((rawKey: string) =>
    Layer.effect(
      AccountRuntime,
      makeAccountRuntime(rawKey, platformFor, options?.indexedDb),
    ),
  )
  const accountRuntime = Atom.family((rawKey: string) =>
    Atom.runtime(accountLayer(rawKey)),
  )
  const browserOwner = Atom.family((rawKey: string) =>
    Layer.effect(
      BrowserReplica.Owner,
      Effect.map(AccountRuntime, (runtime) =>
        BrowserReplica.Owner.of({
          userId: runtime.account.userId,
          platform: runtime.platform,
          options: { _tag: "AccountTransport", transport: runtime.transport },
        }),
      ),
    ).pipe(Layer.provide(accountLayer(rawKey))),
  )
  // The persistent character locals receive the cache capability explicitly
  // from the account runtime graph; no ambient lookup or Owner field.
  const directoryCacheLayer = Atom.family((rawKey: string) =>
    Layer.effect(
      DirectoryCacheService,
      Effect.map(AccountRuntime, (runtime) => runtime.directoryCache),
    ).pipe(Layer.provide(accountLayer(rawKey))),
  )
  // Each vertical consumes the one account projection owner under its own
  // narrow native version. The app schema owns the physical tables; a domain
  // never imports it.
  const preferenceProjection = Atom.family((rawKey: string) =>
    Layer.effect(
      ProjectionDatabase<typeof PreferenceProjectionVersion>(),
      Effect.map(AccountRuntime, (runtime) => runtime.projection),
    ).pipe(Layer.provide(accountLayer(rawKey))),
  )
  const bookmarkProjection = Atom.family((rawKey: string) =>
    Layer.effect(
      ProjectionDatabase<typeof BookmarkProjectionVersion>(),
      Effect.map(AccountRuntime, (runtime) => runtime.projection),
    ).pipe(Layer.provide(accountLayer(rawKey))),
  )
  const characterProjection = Atom.family((rawKey: string) =>
    Layer.effect(
      ProjectionDatabase<typeof CharacterProjectionVersion>(),
      Effect.map(AccountRuntime, (runtime) => runtime.projection),
    ).pipe(Layer.provide(accountLayer(rawKey))),
  )

  const directory = Atom.family((rawKey: string) =>
    accountRuntime(rawKey)
      .atom(
        Effect.gen(function* () {
          const runtime = yield* AccountRuntime
          return yield* DirectoryRuntime.makeDirectoryRuntime(runtime.account, {
            cache: runtime.directoryCache,
            projection: {
              persistent: runtime.platform.persistent,
              journal: runtime.platform.directoryJournal,
            },
          })
        }),
      )
      .pipe(Atom.withServerValueInitial),
  )

  const editorAuthority = Atom.family((_rawKey: string) =>
    Atom.make<Option.Option<DirectoryRuntime.EditorAuthority>>(Option.none()),
  )

  const preferences = accountReplica({
    layer: (rawKey) =>
      PreferencesReplica.layer(browserOwner(rawKey)).pipe(
        Layer.provide(preferenceProjection(rawKey)),
      ),
    spaceId: (account) => preferenceStoreIdFor(account.userId),
    definition: PreferencesDefinition,
  })
  const bookmarks = accountReplica({
    layer: (rawKey) =>
      BookmarksReplica.layer(browserOwner(rawKey)).pipe(
        Layer.provide(bookmarkProjection(rawKey)),
      ),
    spaceId: (account) => bookmarkStoreIdFor(account.userId),
    definition: BookmarksDefinition,
  })
  // Narrow bookmark-local maintenance action: rebuilds only the resource's
  // derived rows/progress from the durable journal. It is not a replicated
  // event or a generic maintenance framework.
  const bookmarkRebuild = Atom.family((rawKey: string) =>
    bookmarks.graph(rawKey).runtime.fn<void>()(() =>
      BookmarksRuntime.BookmarkProjectionRuntime.use(
        (runtime) => runtime.rebuild,
      ).pipe(Effect.asVoid),
    ),
  )
  // Narrow preference-local maintenance action: rebuilds only the resource's
  // derived assignment rows/progress from the durable journal. It is not a
  // replicated event or a generic maintenance framework.
  const preferenceRebuild = Atom.family((rawKey: string) =>
    preferences.graph(rawKey).runtime.fn<void>()(() =>
      PreferenceProjectionRuntime.use((runtime) => runtime.rebuild).pipe(
        Effect.asVoid,
      ),
    ),
  )

  const characterReplica = Atom.family((rawKey: string) => {
    const config = decodeReplicaKey(rawKey)
    const account = accountKey(config)
    return CharacterRuntime.makeAtom(config, {
      owner: browserOwner(account),
      cache: directoryCacheLayer(account),
      projection: characterProjection(account),
      directory: directory(account),
      authority: editorAuthority(rawKey),
    })
  })
  const editorAccess = Atom.family((rawKey: string) =>
    Atom.make((get) => {
      const current = get(characterReplica(rawKey))
      return AsyncResult.isSuccess(current)
        ? get(current.value.editorAccess)
        : Option.none()
    }),
  )

  return {
    accountRuntime,
    characterReplica,
    preferences: (account: AccountKey) => preferences.at(account),
    bookmarks: (account: AccountKey) => bookmarks.at(account),
    bookmarkRebuild: (account: AccountKey) =>
      bookmarkRebuild(accountKey(account)),
    preferencesRebuild: (account: AccountKey) =>
      preferenceRebuild(accountKey(account)),
    directory,
    editorAuthority,
    editorAccess,
  }
}

/** The browser app's single atom graph. Each account registry gets its own values. */
export const replicaAtoms = makeReplicaAtoms(
  (account) => BrowserPlatform.make(account.serverUrl),
  // The browser root supplies the native factory explicitly; tests inject one.
  { indexedDb: IndexedDb.layerWindow },
)

export const describeCause = (cause: unknown): string => {
  const error = Cause.isCause(cause) ? Cause.squash(cause) : cause
  return error instanceof Error ? error.message : String(error)
}

export const useDirectory = (account: AccountKey) =>
  useAtomValue(replicaAtoms.directory(accountKey(account)))
