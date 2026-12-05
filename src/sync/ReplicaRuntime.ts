import { useAtomSet, useAtomSuspense, useAtomValue } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import { Atom } from "effect/reactivity"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as AtomRegistry from "effect/reactivity/AtomRegistry"
import { RpcClient } from "effect/rpc"
import * as Schema from "effect/Schema"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { use, useEffect, useMemo } from "react"
import { browser } from "react-dom"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import * as BookmarksReplica from "../bookmarks/BookmarksReplica.ts"
import type { DirectoryClientError } from "../directory/Client.ts"
import * as DirectoryRuntime from "../directory/Runtime.ts"
import * as BrowserReplica from "../replication/BrowserReplica.ts"
import * as ReplicaAtom from "../replication/ReplicaAtom.ts"
import {
  resolveReplicaAddress,
  type AccountReplicaPlatform,
  type ReplicaLeaseError,
} from "../replication/ReplicaPlatform.ts"
import * as BrowserPlatform from "./BrowserPlatform.ts"
import * as CharacterReplica from "./CharacterReplica.ts"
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
export const makeReplicaAtoms = (options: {
  readonly platformFor: (account: AccountKey) => AccountReplicaPlatform
  readonly fetchDirectorySnapshot?: (
    account: AccountKey,
  ) => Effect.Effect<unknown, DirectoryClientError>
  readonly gateOnPendingAccess?: boolean
}) => {
  const { platformFor, fetchDirectorySnapshot } = options
  const accountLayer = Atom.family((rawKey: string) =>
    Layer.effect(AccountRuntime, makeAccountRuntime(rawKey, platformFor)),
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

  const directory = Atom.family((rawKey: string) =>
    accountRuntime(rawKey)
      .atom(
        Effect.gen(function* () {
          const runtime = yield* AccountRuntime
          const registry = yield* AtomRegistry.AtomRegistry
          let directoryRuntime: DirectoryRuntime.DirectoryRuntime | undefined
          const created = yield* DirectoryRuntime.makeDirectoryRuntime(
            runtime.account,
            {
              persistent: runtime.platform.persistent,
              journal: runtime.platform.directoryJournal,
            },
            {
              ...(fetchDirectorySnapshot === undefined
                ? {}
                : {
                    fetchSnapshot: () =>
                      fetchDirectorySnapshot(runtime.account),
                  }),
              onInvalidated: (characterId) =>
                directoryRuntime === undefined
                  ? Effect.void
                  : invalidateCharacter(
                      registry,
                      replicaKey({ ...runtime.account, characterId }),
                      directoryRuntime,
                    ),
            },
          )
          directoryRuntime = created
          return created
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

  const incarnation = Atom.family(() => Atom.make(0))
  type ActiveActivation = {
    readonly closeActivation: Effect.Effect<void>
    readonly assertCurrent: Effect.Effect<void, ReplicaLeaseError>
  }
  /**
   * A confirmed editor grant only re-arms the destructive reset after the
   * evidence behind it changes. Rebuilding an activation re-observes the same
   * authority, which must not turn a single downgrade into a reset loop.
   */
  type AccessLatch = {
    readonly armed: boolean
    /** A reset for this loss failed and may be retried on trusted evidence. */
    readonly failed?: boolean
    readonly loss:
      | {
          readonly authority: string
          readonly directoryRevision: number | undefined
        }
      | undefined
  }
  /** Per-registry lifecycle state; each account registry owns its own values. */
  type RegistryState = {
    readonly active: Map<string, ActiveActivation>
    readonly latches: Map<string, AccessLatch>
    /**
     * Durable generation bump already happened for this character. A retry
     * then only rebuilds and refetches the accepted snapshot instead of
     * discarding a second generation.
     */
    readonly bumped: Set<string>
    /** Raw keys where this account session held editor access. */
    readonly editors: Set<string>
  }
  const registryStates = new WeakMap<AtomRegistry.AtomRegistry, RegistryState>()
  const stateFor = (registry: AtomRegistry.AtomRegistry): RegistryState => {
    let state = registryStates.get(registry)
    if (state === undefined) {
      state = {
        active: new Map(),
        latches: new Map(),
        bumped: new Set(),
        editors: new Set(),
      }
      registryStates.set(registry, state)
    }
    return state
  }
  /**
   * Did this resolution learn anything newer than the failed reset's loss?
   * Cached or expired evidence cannot confirm a grant, so it never re-arms the
   * destructive reset. An inherited authority is the same observation a
   * rebuilt activation sees; only an authority change while active counts.
   */
  const isNewerLossEvidence = (
    access: DirectoryRuntime.ResolvedEditorAccess,
    loss: NonNullable<AccessLatch["loss"]>,
  ) => {
    if (!access.authorityConfirmed) return false
    switch (access.evidence._tag) {
      case "Directory":
        return (
          loss.directoryRevision === undefined ||
          access.evidence.revision > loss.directoryRevision
        )
      case "Authority":
        return (
          access.evidence.observation === "Update" &&
          access.authority !== loss.authority
        )
      case "None":
        return false
    }
  }
  /** True while a destructive access change is discarding and rebuilding one activation. */
  const resetting = Atom.family((_rawKey: string) => Atom.make(false))
  /** True when the discard succeeded but the accepted snapshot could not be refetched. */
  const resetFailed = Atom.family((_rawKey: string) => Atom.make(false))
  /**
   * A viewer downgrade is announced once per account session. A viewer who
   * started as a viewer (never held editor here) sees no revocation dialog.
   */
  const downgraded = Atom.family((_rawKey: string) => Atom.make(false))
  const characterIncarnation = Atom.family((key: string) => {
    const split = key.lastIndexOf(":")
    const rawKey = key.slice(0, split)
    const config = decodeReplicaKey(rawKey)
    const account = accountKey(config)
    return CharacterRuntime.makeAtom(config, {
      owner: browserOwner(account),
      directory: directory(account),
      authority: editorAuthority(rawKey),
      gateOnPendingAccess: options.gateOnPendingAccess === true,
      onActivation: (registry, replica) =>
        Effect.sync(() => stateFor(registry).active.set(rawKey, replica)).pipe(
          Effect.asVoid,
        ),
      onDeactivation: (registry, replica) =>
        Effect.sync(() => {
          const active = stateFor(registry).active
          if (active.get(rawKey) === replica) active.delete(rawKey)
        }),
      onStale: (registry) =>
        Effect.gen(function* () {
          const directoryRuntime = yield* AtomRegistry.getResult(
            registry,
            directory(account),
            { suspendOnWaiting: true },
          )
          yield* invalidateCharacter(registry, rawKey, directoryRuntime)
        }).pipe(Effect.ignoreCause),
      onResolvedAccess: (registry, access, replica) =>
        Effect.gen(function* () {
          const state = stateFor(registry)
          const latches = state.latches
          const previous = latches.get(rawKey)
          const destructiveLoss = access.accessLoss === "Confirmed"
          const editor =
            access.permission._tag === "Member" &&
            access.permission.role !== "viewer"
          const viewer =
            access.permission._tag === "Member" &&
            access.permission.role === "viewer"
          if (editor) {
            state.editors.add(rawKey)
            registry.set(downgraded(rawKey), false)
          } else if (destructiveLoss && viewer && state.editors.has(rawKey)) {
            registry.set(downgraded(rawKey), true)
          }
          if (destructiveLoss) {
            // Already resetting or successfully reset for this evidence. A
            // failed reset retries only for evidence newer than the loss it
            // failed on; the error update from that failure is not evidence.
            if (previous?.armed === false && previous.failed !== true) return
            if (
              previous?.armed === false &&
              previous.failed === true &&
              (previous.loss === undefined ||
                !isNewerLossEvidence(access, previous.loss))
            )
              return
            const loss = {
              authority: access.authority,
              directoryRevision:
                access.evidence._tag === "Directory"
                  ? access.evidence.revision
                  : undefined,
            }
            latches.set(rawKey, { armed: false, failed: false, loss })
            // A confirmed viewer reset resumes normal read-only sync: clear
            // only this character's manual offline marker. The replacement
            // opens online and downloads accepted state; a later manual pause
            // is a new choice that repeated snapshots must not override. A
            // failed reset retries the same epoch and must not clear again.
            if (viewer && previous?.failed !== true) {
              yield* replica.resumeOnline
            }
            yield* Effect.forkDetach(
              resetCharacter(registry, rawKey).pipe(
                Effect.matchCauseEffect({
                  onFailure: (cause) =>
                    Effect.gen(function* () {
                      // Keep the old activation replaceable: the next confirmed
                      // snapshot retries the refetch without a second discard.
                      latches.set(rawKey, { armed: false, failed: true, loss })
                      registry.set(resetFailed(rawKey), true)
                      yield* Effect.logError(
                        "confirmed access loss reset failed",
                        cause,
                      )
                    }),
                  onSuccess: () => {
                    latches.set(rawKey, { armed: false, loss })
                    registry.set(resetFailed(rawKey), false)
                    return Effect.void
                  },
                }),
              ),
            )
            return
          }
          if (
            editor &&
            previous?.armed === false &&
            previous.loss !== undefined &&
            isNewerLossEvidence(access, previous.loss)
          ) {
            latches.set(rawKey, { armed: true, loss: undefined })
            // A trusted editor grant ends the failed-reset retry cycle: the
            // alert is stale, and a later loss must discard the new generation
            // rather than skip the durable bump from the previous cycle.
            state.bumped.delete(rawKey)
            registry.set(resetFailed(rawKey), false)
          }
        }),
    })
  })
  const characterReplica = Atom.family((rawKey: string) =>
    Atom.make((get) =>
      get(characterIncarnation(`${rawKey}:${get(incarnation(rawKey))}`)),
    ),
  )
  const replaceCharacter = (
    registry: AtomRegistry.AtomRegistry,
    rawKey: string,
  ) =>
    Effect.gen(function* () {
      const active = stateFor(registry).active
      const current = active.get(rawKey)
      if (current !== undefined) {
        yield* current.closeActivation
        active.delete(rawKey)
      }
      registry.set(incarnation(rawKey), registry.get(incarnation(rawKey)) + 1)
    })
  /** Close one captured activation, never a replacement that already registered. */
  const closeCaptured = (
    registry: AtomRegistry.AtomRegistry,
    rawKey: string,
    captured: ActiveActivation | undefined,
  ) =>
    Effect.gen(function* () {
      if (captured === undefined) return
      const active = stateFor(registry).active
      if (active.get(rawKey) === captured) active.delete(rawKey)
      yield* captured.closeActivation
    })
  /**
   * Discard one character's journal generation and rebuild its activation.
   * The generation advances before any UI rebuild, so the old activation can
   * never upload its pending entries to the new database. A failed accepted
   * refetch is retried without discarding a second generation.
   */
  const resetCharacter = (
    registry: AtomRegistry.AtomRegistry,
    rawKey: string,
  ) =>
    Effect.gen(function* () {
      registry.set(resetting(rawKey), true)
      const config = decodeReplicaKey(rawKey)
      const account = accountKey(config)
      const accountContext = yield* AtomRegistry.getResult(
        registry,
        accountRuntime(account),
        { suspendOnWaiting: true },
      )
      const runtime = Context.get(accountContext, AccountRuntime)
      const logicalDatabase = CharacterReplica.journalDatabase(config)
      const address = runtime.platform.resolveAddress(logicalDatabase)
      const lease = yield* runtime.platform.acquireReplicaLease(
        address.database,
      )
      const bumped = stateFor(registry).bumped
      if (!bumped.has(rawKey)) {
        // Durable discard first: the old activation can no longer write the
        // new generation. Record the stage so a failed refetch retries without
        // advancing again.
        yield* lease.reset
        bumped.add(rawKey)
      }
      const directoryRuntime = yield* AtomRegistry.getResult(
        registry,
        directory(account),
        { suspendOnWaiting: true },
      )
      // Clearing the local projection is local, but it is required: the
      // activation whose generation was replaced must not keep a persisted
      // overlay that could resurrect its discarded value. A failure therefore
      // aborts the rebuild (the transport is already denied) and the latch
      // retries on newer trusted evidence.
      yield* directoryRuntime
        .clearCharacterProjection(config.characterId)
        .pipe(Effect.tapError(directoryRuntime.reportFailure))
      // Capture the activation before switching the atom, then close that one
      // after the rebuild request: closing the map entry afterwards could hit
      // the replacement the atom already registered.
      const previousActivation = stateFor(registry).active.get(rawKey)
      registry.set(incarnation(rawKey), registry.get(incarnation(rawKey)) + 1)
      yield* closeCaptured(registry, rawKey, previousActivation)
      // Refetch accepted access. If this fails the rebuild is already healthy;
      // the latch retries on the next trusted snapshot without another bump.
      yield* directoryRuntime.service.refreshSnapshot
      bumped.delete(rawKey)
      yield* directoryRuntime.publishReset(config.characterId)
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => registry.set(resetting(rawKey), false)),
      ),
    )
  /**
   * Another tab advanced this journal's generation. The old activation is
   * stale by definition, so rebuild on the current generation without bumping
   * it again, and without uploading anything from the abandoned journal.
   */
  const invalidateCharacter = (
    registry: AtomRegistry.AtomRegistry,
    rawKey: string,
    directoryRuntime: DirectoryRuntime.DirectoryRuntime,
  ) =>
    Effect.gen(function* () {
      if (registry.get(resetting(rawKey))) return
      const current = stateFor(registry).active.get(rawKey)
      // The broadcast is only an invalidation hint. Rebuild only when this
      // activation's authoritative generation lease disagrees with storage;
      // never advance the generation from a hint.
      const stale =
        current === undefined ||
        (yield* current.assertCurrent.pipe(
          Effect.as(false),
          Effect.exit,
          Effect.map(Exit.isFailure),
        ))
      if (!stale) return
      registry.set(resetting(rawKey), true)
      const config = decodeReplicaKey(rawKey)
      // Never rebuild over a stale overlay. The hint is retried by the 1s
      // generation check, and the stale activation stays fenced meanwhile.
      yield* directoryRuntime
        .clearCharacterProjection(config.characterId)
        .pipe(Effect.tapError(directoryRuntime.reportFailure))
      const previousActivation = stateFor(registry).active.get(rawKey)
      registry.set(incarnation(rawKey), registry.get(incarnation(rawKey)) + 1)
      yield* closeCaptured(registry, rawKey, previousActivation)
      yield* directoryRuntime.service.refreshSnapshot.pipe(Effect.ignoreCause)
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => registry.set(resetting(rawKey), false)),
      ),
    )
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
    replaceCharacter,
    resetCharacter,
    resetting,
    resetFailed,
    downgraded,
    preferences: (account: AccountKey) => preferenceGraph(accountKey(account)),
    bookmarks: (account: AccountKey) => bookmarkGraph(accountKey(account)),
    directory,
    editorAuthority,
    editorAccess,
  }
}

/** The browser app's single atom graph. Each account registry gets its own values. */
export const replicaAtoms = makeReplicaAtoms({
  platformFor: (account) => BrowserPlatform.make(account.serverUrl),
  gateOnPendingAccess: true,
})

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
      /** A destructive access change is discarding and rebuilding this character. */
      readonly resetting: boolean
      /** The discard succeeded but the accepted snapshot could not be refetched. */
      readonly resetFailed: boolean
      /** This tab held editor access here before a confirmed viewer downgrade. */
      readonly downgraded: boolean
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
  }, [authority, setAuthority])
  const result = useAtomSuspense(replicaAtoms.characterReplica(rawKey), {
    includeFailure: true,
  })
  const effective = useAtomValue(replicaAtoms.editorAccess(rawKey))
  const resetting = useAtomValue(replicaAtoms.resetting(rawKey))
  const resetFailed = useAtomValue(replicaAtoms.resetFailed(rawKey))
  const downgraded = useAtomValue(replicaAtoms.downgraded(rawKey))
  if (AsyncResult.isSuccess(result)) {
    return {
      _tag: "Ready",
      replica: result.value,
      permission: Option.isSome(effective)
        ? effective.value.permission
        : authority.permission,
      accessAllowed: Option.isSome(effective)
        ? effective.value.accessAllowed
        : authority._tag !== "Expired" &&
          authority.permission._tag !== "NoAccess",
      resetting,
      resetFailed,
      downgraded,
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
