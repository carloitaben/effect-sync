import { useAtomSet, useAtomSuspense, useAtomValue } from "@effect/atom-react"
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
import { use, useEffect, useMemo } from "react"
import { browser } from "react-dom"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import * as BookmarksReplica from "../bookmarks/BookmarksReplica.ts"
import * as BookmarksRuntime from "../bookmarks/BookmarksRuntime.ts"
import { makeDirectoryCache } from "../directory/Cache.ts"
import {
  DirectoryCacheService,
  makeDirectoryCacheService,
} from "../directory/CacheService.ts"
import * as DirectoryRuntime from "../directory/Runtime.ts"
import { PreferenceProjectionRuntime } from "../preferences/PreferenceRuntime.ts"
import { makeAccountProjection } from "../replication/AccountProjection.ts"
import {
  AccountProjectionSchema,
  accountProjectionDatabase,
} from "../replication/AccountProjectionSchema.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as ReplicaAtom from "../replication/ReplicaAtom.ts"
import {
  resolveReplicaAddress,
  type AccountReplicaPlatform,
} from "../replication/ReplicaPlatform.ts"
import * as BrowserPlatform from "./BrowserPlatform.ts"
import * as CharacterRuntime from "./CharacterRuntime.ts"
import * as PreferencesReplica from "./PreferencesReplica.ts"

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
      schema: AccountProjectionSchema,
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
>()("ReplicaRuntime/AccountRuntime") {}

const accountGraphs = <Graph extends { readonly runtime: Atom.Atom<unknown> }>(
  make: (key: string) => Graph,
) => {
  // Atom.family holds results weakly. A mounted selector or command holds the
  // runtime, which must keep its graph available when another atom is requested.
  const owners = new WeakMap<Atom.Atom<unknown>, Graph>()
  return Atom.family((key: string) => {
    const graph = make(key)
    owners.set(graph.runtime, graph)
    return graph
  })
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
          projection: runtime.projection,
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

  const preferencesLayer = Atom.family((rawKey: string) =>
    PreferencesReplica.layer(browserOwner(rawKey)),
  )
  const preferenceGraph = accountGraphs((rawKey) =>
    ReplicaAtom.make(preferencesLayer(rawKey)),
  )
  const bookmarksLayer = Atom.family((rawKey: string) =>
    BookmarksReplica.layer(browserOwner(rawKey)),
  )
  const bookmarkGraph = accountGraphs((rawKey) =>
    ReplicaAtom.make(bookmarksLayer(rawKey)),
  )
  // Narrow bookmark-local maintenance action: rebuilds only the resource's
  // derived rows/progress from the durable journal. It is not a replicated
  // event or a generic maintenance framework.
  const bookmarkRebuild = Atom.family((rawKey: string) =>
    bookmarkGraph(rawKey).runtime.fn<void>()(() =>
      BookmarksRuntime.BookmarkProjectionRuntime.use(
        (runtime) => runtime.rebuild,
      ).pipe(Effect.asVoid),
    ),
  )
  // Narrow preference-local maintenance action: rebuilds only the resource's
  // derived assignment rows/progress from the durable journal. It is not a
  // replicated event or a generic maintenance framework.
  const preferenceRebuild = Atom.family((rawKey: string) =>
    preferenceGraph(rawKey).runtime.fn<void>()(() =>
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
    preferences: (account: AccountKey) => preferenceGraph(accountKey(account)),
    bookmarks: (account: AccountKey) => bookmarkGraph(accountKey(account)),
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

export type ReplicaResult =
  | {
      readonly _tag: "Ready"
      readonly replica: CharacterRuntime.CharacterRuntime & {
        readonly editorAccess: Atom.Atom<
          Option.Option<DirectoryRuntime.ResolvedEditorAccess>
        >
      }
      readonly permission: PermissionStatus
      readonly accessAllowed: boolean
    }
  | { readonly _tag: "Failed"; readonly error: string }

/**
 * Reads the replica atom owned by the current account registry. A fresh registry
 * starts in `Initial`; it can never observe a previous account's successful
 * replica or a previous character's mutation.
 */
export const useReplica = (
  key: ReplicaKey,
  authority: DirectoryRuntime.EditorAuthority,
): ReplicaResult => {
  use(browser("The character replica is initialized in the browser."))
  const rawKey = replicaKey(key)
  const setAuthority = useAtomSet(replicaAtoms.editorAuthority(rawKey))
  useEffect(() => {
    setAuthority(Option.some(authority))
  }, [authority.permission, authority.sessionExpired, setAuthority])
  const result = useAtomSuspense(replicaAtoms.characterReplica(rawKey), {
    includeFailure: true,
  })
  const effective = useAtomValue(replicaAtoms.editorAccess(rawKey))
  if (AsyncResult.isSuccess(result)) {
    return {
      _tag: "Ready",
      replica: result.value,
      permission: Option.isSome(effective)
        ? effective.value.permission
        : authority.permission,
      accessAllowed: Option.isSome(effective)
        ? effective.value.accessAllowed
        : !authority.sessionExpired && authority.permission._tag !== "NoAccess",
    }
  }
  return { _tag: "Failed", error: describeCause(result.cause) }
}

/** Reads the replica's native async state without suspending or activating it during SSR. */
export const useReplicaState = (key: ReplicaKey) =>
  useAtomValue(replicaAtoms.characterReplica(replicaKey(key)))

/**
 * Subscribes to a SubscriptionRef through an Atom in the current React registry
 * and returns its current value.
 */
export const useSubscriptionRef = <A>(
  ref: SubscriptionRef.SubscriptionRef<A>,
): A => useAtomValue(useMemo(() => Atom.subscriptionRef(ref), [ref]))

export const useDirectory = (account: AccountKey) => {
  const result = useAtomValue(replicaAtoms.directory(accountKey(account)))
  return result
}
