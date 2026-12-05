import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import type { SyncState } from "../sync/CharacterReplica.ts"
import type { CharacterRuntime } from "../sync/CharacterRuntime.ts"
import type { AccountKey } from "../sync/ReplicaRuntime.ts"
import * as DirectoryClient from "./Client.ts"
import * as LocalProjection from "./LocalProjection.ts"

const ProjectionHint = Schema.Struct({
  type: Schema.Literal("directory-projection"),
  characterId: Schema.String,
})
const ResetHint = Schema.Struct({
  type: Schema.Literal("replica-reset"),
  characterId: Schema.String,
})
const decodeHint = Schema.decodeUnknownOption(
  Schema.Union([ProjectionHint, ResetHint]),
)
const channelName = (account: AccountKey) =>
  `effect-directory:${new URL(account.serverUrl).toString().replace(/\/+$/, "")}:${account.userId}`

export const makeDirectoryRuntime = (
  account: AccountKey,
  platform: LocalProjection.LocalProjectionPlatform,
  options?: {
    readonly fetchSnapshot?: () => Effect.Effect<
      unknown,
      DirectoryClient.DirectoryClientError
    >
    /** Another tab discarded this character's journal; rebuild from its generation. */
    readonly onInvalidated?: (
      characterId: string,
    ) => Effect.Effect<void, DirectoryClient.DirectoryClientError>
  },
) =>
  Effect.gen(function* () {
    const service = yield* DirectoryClient.makeClientDirectory({
      ...account,
      ...options,
    }).pipe(Effect.provide(platform.persistent))
    const reader = yield* LocalProjection.makeLocalProjectionReader(account, {
      persistent: platform.persistent,
      journal: platform.journal,
    })

    const reportFailure = (cause: unknown) =>
      SubscriptionRef.update(service.state, (state) => ({
        ...state,
        error: { _tag: "Unavailable" as const, cause },
      }))
    const project = Effect.fn("DirectoryRuntime.project")(function* (
      characterId: string,
    ) {
      const known = yield* service.knownIds
      if (!known.includes(characterId)) return
      const result = yield* reader
        .read(characterId)
        .pipe(Effect.tapError(reportFailure))
      if (result._tag === "NotCached") {
        // No readable identity means no journal can back a local overlay. Drop a
        // stale projection so bootstrap cannot reuse a discarded value; a real
        // offline cache reapplies itself once its journal is readable again.
        yield* service
          .clearLocalProjection(characterId)
          .pipe(Effect.tapError(reportFailure))
        return
      }
      yield* service
        .applyLocalProjection(
          characterId,
          result.character,
          result.pendingScalar,
        )
        .pipe(Effect.tapError(reportFailure))
    })
    const projectKnown = Effect.fn("DirectoryRuntime.projectKnown")(
      function* () {
        const ids = yield* service.knownIds
        yield* Effect.forEach(ids, (id) => project(id).pipe(Effect.ignore), {
          discard: true,
          concurrency: 4,
        })
      },
    )
    let refreshing = false
    const refresh = Effect.fn("DirectoryRuntime.refresh")(function* () {
      if (typeof document === "undefined" || !onlineAndVisible()) return
      if (refreshing) return
      refreshing = true
      yield* Effect.gen(function* () {
        yield* projectKnown().pipe(Effect.ignore)
        yield* service.refreshSnapshot.pipe(
          Effect.tapError((error) =>
            error._tag === "AuthRequired" && typeof window !== "undefined"
              ? Effect.sync(() =>
                  window.dispatchEvent(
                    new CustomEvent("effect-sync:auth-required", {
                      detail: { serverUrl: account.serverUrl },
                    }),
                  ),
                )
              : Effect.void,
          ),
          Effect.ignore,
        )
        yield* projectKnown().pipe(Effect.ignore)
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            refreshing = false
          }),
        ),
      )
    })
    const onlineAndVisible = () =>
      typeof document !== "undefined" &&
      document.visibilityState === "visible" &&
      navigator.onLine

    let channel: BroadcastChannel | undefined
    if (typeof window !== "undefined" && typeof document !== "undefined") {
      channel =
        typeof BroadcastChannel === "function"
          ? yield* Effect.acquireRelease(
              Effect.sync(() => new BroadcastChannel(channelName(account))),
              (instance) => Effect.sync(() => instance.close()),
            )
          : undefined
      const hints =
        channel === undefined
          ? Stream.empty
          : Stream.fromEventListener<MessageEvent>(channel, "message", {
              capture: false,
              passive: false,
              bufferSize: 32,
            }).pipe(
              Stream.map((event) => decodeHint(event.data)),
              Stream.filter((hint) => hint._tag === "Some"),
              Stream.map((hint) => hint.value),
            )
      const lifecycle = Stream.mergeAll(
        [
          Stream.fromEventListener<Event>(window, "online", {
            capture: false,
            passive: false,
            bufferSize: 1,
          }),
          Stream.fromEventListener<Event>(document, "visibilitychange", {
            capture: false,
            passive: false,
            bufferSize: 1,
          }),
        ],
        { concurrency: 2, bufferSize: 2 },
      )
      yield* Effect.forkScoped(
        lifecycle.pipe(
          Stream.runForEach(() =>
            Effect.suspend(() =>
              onlineAndVisible() ? refresh() : Effect.void,
            ),
          ),
        ),
      )
      yield* Effect.forkScoped(
        hints.pipe(
          Stream.runForEach((hint) =>
            hint.type === "directory-projection"
              ? project(hint.characterId).pipe(Effect.ignore)
              : (
                  options?.onInvalidated?.(hint.characterId) ?? Effect.void
                ).pipe(Effect.ignore),
          ),
        ),
      )
      yield* Effect.forkScoped(
        refresh().pipe(
          Effect.ignore,
          Effect.repeat(Schedule.spaced("30 seconds")),
        ),
      )
    }

    const publishProjection = (characterId: string) =>
      Effect.sync(() => {
        channel?.postMessage({ type: "directory-projection", characterId })
      })
    const publishReset = (characterId: string) =>
      Effect.sync(() => {
        channel?.postMessage({ type: "replica-reset", characterId })
      })
    const clearCharacterProjection = Effect.fn(
      "DirectoryRuntime.clearCharacterProjection",
    )(function* (characterId: string) {
      yield* service.clearLocalProjection(characterId)
    })

    return {
      service,
      reader,
      refresh,
      project,
      reportFailure,
      publishProjection,
      publishReset,
      clearCharacterProjection,
    }
  })

export type DirectoryRuntime = Effect.Success<
  ReturnType<typeof makeDirectoryRuntime>
>

export type EditorAuthority =
  | { readonly _tag: "Current"; readonly permission: PermissionStatus }
  | { readonly _tag: "Cached"; readonly permission: PermissionStatus }
  | { readonly _tag: "Expired"; readonly permission: PermissionStatus }

/**
 * Stable identity of an authority observation. Refresh diagnostics are excluded
 * so a retry that learned nothing new is not mistaken for a new grant.
 */
export const editorAuthorityKey = (authority: EditorAuthority): string => {
  const permission = authority.permission
  switch (permission._tag) {
    case "Checking":
      return `${authority._tag}:Checking`
    case "Unavailable":
      return `${authority._tag}:Unavailable:${permission.error}`
    case "NoAccess":
      return `${authority._tag}:NoAccess`
    case "Member":
      return `${authority._tag}:Member:${permission.role}`
  }
}

/** Which evidence decided the effective permission, and how fresh it is. */
export type AccessEvidence =
  | {
      readonly _tag: "Authority"
      /**
       * `Initial` is the value an activation inherited when it opened; it may
       * predate the directory snapshot. `Update` arrived while it was open.
       */
      readonly observation: "Initial" | "Update"
    }
  | { readonly _tag: "Directory"; readonly revision: number }
  | { readonly _tag: "None" }

export type ResolvedEditorAccess = {
  readonly permission: PermissionStatus
  readonly accessAllowed: boolean
  /** Lifecycle consumers may discard only for this explicit confirmation. */
  readonly accessLoss: "Unconfirmed" | "Confirmed"
  /** Stable identity of the authority input used for this resolution. */
  readonly authority: string
  /** Only a live session can confirm a grant; cached/expired evidence cannot. */
  readonly authorityConfirmed: boolean
  readonly evidence: AccessEvidence
}

export const resolveEditorAccess = (
  authority: EditorAuthority,
  membership: DirectoryClient.Membership,
  directoryAttemptAtAuthority: number,
  authorityObservation: "Initial" | "Update" = "Update",
): ResolvedEditorAccess => {
  const membershipIsNewer =
    membership._tag !== "Unconfirmed" &&
    membership.revision > directoryAttemptAtAuthority
  let permission = authority.permission
  let evidence: AccessEvidence = {
    _tag: "Authority",
    observation: authorityObservation,
  }
  if (membershipIsNewer) {
    if (membership._tag === "ConfirmedNoAccess") {
      permission = { _tag: "NoAccess", refreshError: undefined }
      evidence = { _tag: "None" }
    } else {
      permission = {
        _tag: "Member",
        role: membership.role,
        refreshError: undefined,
      }
      evidence = { _tag: "Directory", revision: membership.revision }
    }
  }
  const destructive =
    permission._tag === "NoAccess" ||
    (permission._tag === "Member" && permission.role === "viewer")
  return {
    permission,
    accessAllowed: authority._tag !== "Expired" && permission._tag === "Member",
    accessLoss:
      authority._tag === "Current" && destructive ? "Confirmed" : "Unconfirmed",
    authority: editorAuthorityKey(authority),
    authorityConfirmed: authority._tag === "Current",
    evidence,
  }
}

/** Owns binding workers in the character-replica atom's acquisition scope. */
export const observeActiveCharacter = (options: {
  readonly replica: CharacterRuntime
  readonly characterId: string
  readonly onResolvedAccess?: (
    access: ResolvedEditorAccess,
  ) => Effect.Effect<void>
  readonly directories: Stream.Stream<
    AsyncResult.AsyncResult<DirectoryRuntime, unknown>
  >
  readonly authority: Stream.Stream<Option.Option<EditorAuthority>>
}) =>
  Effect.gen(function* () {
    const access = yield* SubscriptionRef.make<
      Option.Option<ResolvedEditorAccess>
    >(Option.none())
    const accessLock = yield* Semaphore.make(1)
    let currentDirectory: DirectoryRuntime | undefined
    let currentAuthority: Option.Option<EditorAuthority> = Option.none()
    let authorityObservation: "Initial" | "Update" = "Initial"
    let observedAuthority: string | undefined
    let firstAuthorityEmission = true
    let directoryAttemptAtAuthority = 0
    const resolveAccess = accessLock.withPermits(1)(
      Effect.gen(function* () {
        if (Option.isNone(currentAuthority)) return
        const authority = currentAuthority.value
        let membership: DirectoryClient.Membership = { _tag: "Unconfirmed" }
        if (currentDirectory !== undefined) {
          membership = yield* currentDirectory.service.membership(
            options.characterId,
          )
        }
        const resolved = resolveEditorAccess(
          authority,
          membership,
          directoryAttemptAtAuthority,
          authorityObservation,
        )
        // Publish the gate before any reset decision so a destructive
        // resolution stops the old activation from uploading promptly. The
        // rebuilt activation resolves again with an empty journal and may sync.
        const destructiveLoss = resolved.accessLoss === "Confirmed"
        if (destructiveLoss) {
          // Deny before the fallible journal inspection. If inspection fails,
          // the old transport must already be stopped; only an empty journal
          // may re-enable a read-only viewer after the rebuild.
          yield* options.replica.setAccessAllowed(false)
          if (resolved.accessAllowed) {
            const inspection = yield* Effect.exit(options.replica.countPending)
            if (
              Exit.isFailure(inspection) &&
              Cause.hasInterrupts(inspection.cause)
            ) {
              return yield* Effect.failCause(inspection.cause)
            }
            const pending = Exit.isSuccess(inspection)
              ? inspection.value === undefined
                ? !(yield* options.replica.journalEmpty)
                : inspection.value > 0
              : yield* Effect.gen(function* () {
                  // Keep the transport denied and fall back to the durable
                  // journal. A read failure there stays closed (it reports
                  // non-empty), while a completed rebuild has no entries.
                  yield* Effect.logWarning(
                    "pending journal inspection failed during access loss",
                    inspection.cause,
                  )
                  return !(yield* options.replica.journalEmpty)
                })
            if (!pending) {
              yield* options.replica.setAccessAllowed(resolved.accessAllowed)
            }
          }
        } else {
          yield* options.replica.setAccessAllowed(resolved.accessAllowed)
        }
        if (options.onResolvedAccess !== undefined) {
          yield* options.onResolvedAccess(resolved)
        }
        yield* SubscriptionRef.set(access, Option.some(resolved))
      }),
    )
    yield* Effect.forkScoped(
      options.authority.pipe(
        Stream.runForEach((value) =>
          Effect.gen(function* () {
            const key = Option.isSome(value)
              ? editorAuthorityKey(value.value)
              : undefined
            // Re-emitting the same authority (for example on a re-render) is
            // not a new grant: keep its original observation and baseline.
            const unchanged = key !== undefined && key === observedAuthority
            // The atom starts as `None`. Only the first real authority is
            // inherited evidence; consuming Initial on None would misclassify
            // the post-mount authority as an in-session update.
            const observation = Option.isNone(value)
              ? authorityObservation
              : firstAuthorityEmission
                ? "Initial"
                : unchanged
                  ? authorityObservation
                  : "Update"
            if (Option.isSome(value)) firstAuthorityEmission = false
            observedAuthority = key
            currentAuthority = value
            authorityObservation = observation
            if (Option.isSome(value) && value.value._tag === "Current") {
              if (!unchanged) {
                // An inherited authority predates any snapshot this activation
                // can already see, so the directory is always allowed to win.
                directoryAttemptAtAuthority =
                  observation === "Initial" || currentDirectory === undefined
                    ? 0
                    : (yield* SubscriptionRef.get(
                        currentDirectory.service.state,
                      )).snapshotAttempt
              }
            }
            yield* resolveAccess
          }),
        ),
      ),
    )
    yield* Effect.forkScoped(
      options.directories.pipe(
        Stream.switchMap((result) => {
          currentDirectory = AsyncResult.isSuccess(result)
            ? result.value
            : undefined
          const initial = Stream.fromEffect(resolveAccess)
          return currentDirectory === undefined
            ? initial
            : Stream.merge(
                initial,
                SubscriptionRef.changes(currentDirectory.service.state).pipe(
                  Stream.mapEffect(() => resolveAccess),
                ),
              )
        }),
        Stream.runDrain,
      ),
    )
    yield* Effect.forkScoped(
      options.directories.pipe(
        Stream.switchMap((result) =>
          AsyncResult.isSuccess(result)
            ? Stream.fromEffect(
                bindActiveCharacter(
                  result.value,
                  options.replica,
                  options.characterId,
                ).pipe(Effect.andThen(Effect.never)),
              )
            : Stream.empty,
        ),
        Stream.runDrain,
      ),
    )
    return { access }
  })

/** Scoped projection/ack binding for the currently active character only. */
type ActiveCharacterBindingDirectory = Pick<
  DirectoryRuntime,
  "reader" | "service" | "reportFailure" | "publishProjection" | "refresh"
>
type ActiveCharacterBindingReplica = Pick<
  CharacterRuntime,
  "scalarCommits" | "scalarCommitChanges" | "journalEmpty" | "countPending"
> & {
  readonly syncChanges: Stream.Stream<SyncState>
}

export const bindActiveCharacter = (
  directory: ActiveCharacterBindingDirectory,
  replica: ActiveCharacterBindingReplica,
  characterId: string,
) =>
  Effect.gen(function* () {
    const reconcileLock = yield* Semaphore.make(1)
    let wasPending: boolean | undefined
    // CharacterReplica creates this counter at zero and increments it only for
    // local scalar writes. A non-zero value can therefore be a commit observed
    // before this binding attached (for example, when the directory loads late).
    let lastCommit = 0
    let retry = false
    let retryAttempted = false
    const reconcile = () =>
      reconcileLock.withPermits(1)(
        Effect.gen(function* () {
          const commits = yield* replica.scalarCommits
          const projection = yield* directory.reader
            .read(characterId)
            .pipe(Effect.tapError(directory.reportFailure))
          if (projection._tag === "NotCached") {
            if (!retryAttempted) retry = true
            return
          }
          yield* directory.service
            .applyLocalProjection(
              characterId,
              projection.character,
              projection.pendingScalar,
            )
            .pipe(Effect.tapError(directory.reportFailure))
          const newCommit = commits !== lastCommit
          if (newCommit && projection.pendingScalar) {
            yield* directory.publishProjection(characterId)
          }
          if (!projection.pendingScalar && (newCommit || wasPending === true)) {
            const refresh = directory.refresh()
            yield* wasPending === true
              ? Effect.delay(refresh, "250 millis")
              : refresh
          }
          lastCommit = commits
          wasPending = projection.pendingScalar
          retry = false
          retryAttempted = false
        }).pipe(
          Effect.catchCauseIf(
            (cause) =>
              Cause.hasFails(cause) &&
              !Cause.hasDies(cause) &&
              !Cause.hasInterrupts(cause),
            (cause) =>
              directory.reportFailure(cause).pipe(
                Effect.tap(() =>
                  Effect.sync(() => {
                    if (!retryAttempted) retry = true
                  }),
                ),
              ),
          ),
        ),
      )
    yield* Effect.forkScoped(
      Effect.gen(function* () {
        // Subscribe before the initial read so commits during initialization wake
        // a subsequent reconciliation instead of being lost.
        const changes = Stream.merge(
          replica.scalarCommitChanges.pipe(Stream.map(() => undefined)),
          replica.syncChanges.pipe(Stream.map(() => undefined)),
        )
        yield* Effect.forkScoped(Stream.runForEach(changes, reconcile))
        yield* Effect.forkScoped(
          Effect.forever(
            Effect.sleep("1 second").pipe(
              Effect.andThen(
                Effect.suspend(() => {
                  if (!retry) return Effect.void
                  retry = false
                  retryAttempted = true
                  return reconcile()
                }),
              ),
            ),
          ),
        )
        yield* reconcile()
        yield* Effect.never.pipe(Effect.asVoid)
      }),
    )
  })
