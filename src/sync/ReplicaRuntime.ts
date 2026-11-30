import {
  useAtom,
  useAtomSet,
  useAtomSuspense,
  useAtomValue,
} from "@effect/atom-react"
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
import * as DirectoryRuntime from "../directory/Runtime.ts"
import type { UserPreferenceSetting } from "../preferences/Preferences.ts"
import * as BrowserPlatform from "./BrowserPlatform.ts"
import * as CharacterReplica from "./CharacterReplica.ts"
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

/**
 * The immutable account a registry activation belongs to. It is read once from
 * the account atom key; nothing can change the account inside this scope. Its
 * protocol owns one physical socket; each store still owns its remote client.
 */
export class AccountRuntime extends Context.Service<
  AccountRuntime,
  {
    readonly account: AccountKey
    readonly platform: CharacterReplica.ReplicaPlatform & {
      readonly directoryJournal: CharacterReplica.ReplicaPlatform["journal"]
    }
    readonly transport: SubscriptionRef.SubscriptionRef<CharacterReplica.TransportState>
    readonly protocol: Effect.Effect<RpcClient.Protocol["Service"]>
  }
>()("ReplicaRuntime/AccountRuntime") {}

/**
 * The platform seam is a parameter so tests can construct account runtimes with
 * the same `CharacterReplica` they already use. Production passes the browser
 * platform; no browser API is touched while defining an atom.
 */
export const makeReplicaAtoms = (
  platformFor: (account: AccountKey) => CharacterReplica.AccountReplicaPlatform,
) => {
  const accountRuntime = Atom.family((rawKey: string) =>
    Atom.runtime(
      Layer.effect(
        AccountRuntime,
        Effect.gen(function* () {
          const account = decodeAccountKey(rawKey)
          const accountPlatform = platformFor(account)
          const transport =
            yield* SubscriptionRef.make<CharacterReplica.TransportState>(
              "disconnected",
            )
          const scope = yield* Effect.scope
          const memoMap = yield* Layer.makeMemoMap
          const protocol = Layer.buildWithMemoMap(
            accountPlatform.protocol({
              onConnect: SubscriptionRef.set(transport, "connected"),
              onDisconnect: SubscriptionRef.set(transport, "disconnected"),
            }),
            memoMap,
            scope,
          ).pipe(
            Effect.map((context) => Context.get(context, RpcClient.Protocol)),
          )
          const {
            protocol: _makeProtocol,
            remote,
            ...platform
          } = accountPlatform
          return {
            account,
            transport,
            protocol,
            platform: {
              ...platform,
              remote: (hooks) =>
                Layer.unwrap(
                  Effect.map(protocol, (sharedProtocol) =>
                    remote(hooks, sharedProtocol),
                  ),
                ),
            },
          }
        }),
      ),
    ),
  )

  const directory = Atom.family((rawKey: string) =>
    accountRuntime(rawKey)
      .atom(
        Effect.gen(function* () {
          const runtime = yield* AccountRuntime
          return yield* DirectoryRuntime.makeDirectoryRuntime(runtime.account, {
            persistent: runtime.platform.persistent,
            journal: runtime.platform.directoryJournal,
          })
        }),
      )
      .pipe(Atom.withServerValueInitial),
  )

  const editorAuthority = Atom.family((_rawKey: string) =>
    Atom.make<Option.Option<DirectoryRuntime.EditorAuthority>>(Option.none()),
  )

  const characterReplica = Atom.family((rawKey: string) => {
    const key = decodeReplicaKey(rawKey)
    return accountRuntime(accountKey(key))
      .atom((get) =>
        Effect.gen(function* () {
          const runtime = yield* AccountRuntime
          const replica = yield* CharacterReplica.make(
            {
              userId: runtime.account.userId,
              characterId: key.characterId,
            },
            runtime.platform,
            runtime.transport,
          )
          const binding = yield* DirectoryRuntime.observeActiveCharacter({
            replica,
            characterId: key.characterId,
            authority: get.stream(editorAuthority(rawKey)),
            directories: get.stream(directory(accountKey(key))),
          })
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

  const preferencesReplica = Atom.family((rawKey: string) => {
    const account = decodeAccountKey(rawKey)
    return accountRuntime(accountKey(account))
      .atom(
        Effect.gen(function* () {
          const runtime = yield* AccountRuntime
          return yield* PreferencesReplica.make(
            runtime.account.userId,
            runtime.platform,
          )
        }),
      )
      .pipe(Atom.withServerValueInitial)
  })

  const setPreference = Atom.family((rawKey: string) => {
    const account = decodeAccountKey(rawKey)
    return accountRuntime(accountKey(account)).fn(
      (
        assignment: {
          readonly setting: UserPreferenceSetting
          readonly value: boolean
        },
        get,
      ) =>
        Effect.gen(function* () {
          const replica = yield* get.result(preferencesReplica(rawKey))
          yield* replica.set(assignment.setting, assignment.value)
        }),
      { concurrent: true },
    )
  })

  return {
    accountRuntime,
    characterReplica,
    preferencesReplica,
    setPreference,
    directory,
    editorAuthority,
    editorAccess,
  }
}

/** The browser app's single atom graph. Each account registry gets its own values. */
export const replicaAtoms = makeReplicaAtoms((account) =>
  BrowserPlatform.make(account.serverUrl),
)

const describeFailure = (cause: Cause.Cause<unknown>): string => {
  const error = Cause.squash(cause)
  return error instanceof Error ? error.message : String(error)
}

export type ReplicaResult =
  | {
      readonly _tag: "Ready"
      readonly replica: CharacterReplica.Replica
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
  return { _tag: "Failed", error: describeFailure(result.cause) }
}

/** Reads the replica's native async state without suspending or activating it during SSR. */
export const useReplicaState = (key: ReplicaKey) =>
  useAtomValue(replicaAtoms.characterReplica(replicaKey(key)))

export const useAccountPreferences = (account: AccountKey) => {
  const key = accountKey(account)
  const preferences = useAtomValue(replicaAtoms.preferencesReplica(key))
  const [saveResult, save] = useAtom(replicaAtoms.setPreference(key))
  return { preferences, saveResult, save }
}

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
