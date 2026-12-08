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
import type { CharacterRuntime } from "../character/CharacterRuntime.ts"
import type { ReplicaScope } from "../replication/ReplicaPlatform.ts"
import type { DirectoryCacheServiceShape } from "./CacheService.ts"
import * as DirectoryClient from "./Client.ts"
import * as LocalProjection from "./LocalProjection.ts"

const ProjectionHint = Schema.Struct({
  type: Schema.Literal("directory-projection"),
  characterId: Schema.String,
})
const decodeHint = Schema.decodeUnknownOption(ProjectionHint)
const channelName = (account: ReplicaScope) =>
  `effect-directory:${new URL(account.serverUrl).toString().replace(/\/+$/, "")}:${account.userId}`

/**
 * Account directory runtime over the durable cache. Inactive queries, filters,
 * sorts, resumes, and peer hints read only the cache table; the only journal
 * access is the active character's pending-status check performed by the
 * character binding, never by directory refresh.
 */
export const makeDirectoryRuntime = (
  account: ReplicaScope,
  options: {
    readonly cache: DirectoryCacheServiceShape
    readonly projection: LocalProjection.LocalProjectionPlatform
    readonly fetchSnapshot?: () => Effect.Effect<unknown, unknown>
  },
) =>
  Effect.gen(function* () {
    const service = yield* DirectoryClient.makeClientDirectory({
      ...account,
      cache: options.cache,
      ...(options.fetchSnapshot === undefined
        ? {}
        : { fetchSnapshot: options.fetchSnapshot }),
    })
    const pendingReader = yield* LocalProjection.makePendingScalarReader(
      account,
      options.projection,
    )

    // A visible CacheInvalid is a blocking state recovered only by manual
    // derived-cache reset; a later storage or journal failure must not downgrade
    // its guidance to the generic unavailable error. A valid snapshot commit
    // clears the error through the ordinary refresh path.
    const reportFailure = (cause: unknown) =>
      SubscriptionRef.update(service.state, (state) =>
        state.error?._tag === "CacheInvalid"
          ? state
          : { ...state, error: { _tag: "Unavailable" as const, cause } },
      )
    let refreshing = false
    const refresh = Effect.fn("DirectoryRuntime.refresh")(function* () {
      if (typeof document === "undefined" || !onlineAndVisible()) return
      if (refreshing) return
      refreshing = true
      yield* service.refreshSnapshot().pipe(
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
              // Reload the table only; never read journals or re-materialize.
              Stream.map(() => undefined),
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
          Stream.runForEach(() =>
            service
              .reload()
              .pipe(Effect.tapError(reportFailure), Effect.ignore),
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

    return {
      service,
      refresh,
      reportFailure,
      publishProjection,
      readPendingScalar: pendingReader.read,
    }
  })

export type DirectoryRuntime = Effect.Success<
  ReturnType<typeof makeDirectoryRuntime>
>

export type EditorAuthority = {
  readonly permission: PermissionStatus
  readonly sessionExpired: boolean
}

export type ResolvedEditorAccess = {
  readonly permission: PermissionStatus
  readonly accessAllowed: boolean
}

/** Owns binding workers in the character-replica atom's acquisition scope. */
export const observeActiveCharacter = (options: {
  readonly replica: CharacterRuntime
  readonly characterId: string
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
    const resolveAccess = accessLock.withPermits(1)(
      Effect.gen(function* () {
        if (Option.isNone(currentAuthority)) return
        const authority = currentAuthority.value
        let permission = authority.permission
        if (currentDirectory !== undefined) {
          const membership = yield* currentDirectory.service.membership(
            options.characterId,
          )
          if (membership._tag === "Revoked") {
            permission = { _tag: "NoAccess", refreshError: undefined }
          }
        }
        const accessAllowed =
          !authority.sessionExpired && permission._tag !== "NoAccess"
        yield* options.replica.setAccessAllowed(accessAllowed)
        yield* SubscriptionRef.set(
          access,
          Option.some({ permission, accessAllowed }),
        )
      }),
    )
    yield* Effect.forkScoped(
      options.authority.pipe(
        Stream.runForEach((value) =>
          Effect.gen(function* () {
            currentAuthority = value
            yield* resolveAccess
          }),
        ),
      ),
    )
    yield* Effect.forkScoped(
      options.directories.pipe(
        Stream.runForEach((result) =>
          Effect.gen(function* () {
            currentDirectory = AsyncResult.isSuccess(result)
              ? result.value
              : undefined
            if (currentDirectory !== undefined) {
              const state = currentDirectory.service.state
              yield* Effect.forkScoped(
                Stream.runForEach(
                  SubscriptionRef.changes(state),
                  () => resolveAccess,
                ),
              )
            }
            yield* resolveAccess
          }),
        ),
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
  | "service"
  | "reportFailure"
  | "publishProjection"
  | "refresh"
  | "readPendingScalar"
>
type ActiveCharacterBindingReplica = Pick<
  CharacterRuntime,
  | "scalarCommits"
  | "scalarCommitChanges"
  | "syncChanges"
  | "readPersistedPresence"
>

/**
 * Active-character only. Reads the persisted B presence from the account table
 * and inspects journal pending entries solely to decide the local badge; the
 * directory cache itself is written through one transactional repo call.
 */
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
    const reconcile = () =>
      reconcileLock.withPermits(1)(
        Effect.gen(function* () {
          const commits = yield* replica.scalarCommits
          const pendingExit = yield* Effect.exit(
            directory.readPendingScalar(characterId),
          )
          if (Exit.isFailure(pendingExit)) {
            yield* directory.reportFailure(pendingExit.cause)
            return
          }
          const pending = pendingExit.value
          const state = yield* SubscriptionRef.get(directory.service.state)
          const hasOverlay = state.overlays.some(
            (overlay) =>
              overlay.id === characterId &&
              (overlay.pending || overlay.awaitingCanonicalRevision !== null),
          )
          // A pending overlay can outlive a reload (the write path durably
          // records it before completion), so the ack must key off the overlay
          // itself rather than a pending flag this activation happened to see.
          const overlayPending = state.overlays.some(
            (overlay) => overlay.id === characterId && overlay.pending,
          )
          const member =
            state.snapshotKnown &&
            state.snapshotRows.some((row) => row.id === characterId)
          // Reconcile for local scalar work, an unacknowledged active journal,
          // or a restored overlay's ack. A document-only or peer-hint wake must
          // not re-materialize the journal.
          const newCommit = commits !== lastCommit
          // `pending` is the active character's unacknowledged scalar journal,
          // which can predate this activation (for example, a journal removal
          // imported by a peer and then reloaded). Project it on activation so
          // the directory cache reflects the persisted presence without replay.
          const restoring = member && pending && !hasOverlay
          // Once acknowledged the overlay becomes awaitingCanonical, so a repeat
          // wake cannot re-enter this branch and loop until the snapshot lands.
          const acknowledging = pending === false && overlayPending
          if (!newCommit && !restoring && !acknowledging) return
          if (!member && !hasOverlay) {
            return
          }
          const presenceExit = yield* Effect.exit(replica.readPersistedPresence)
          if (Exit.isFailure(presenceExit)) {
            yield* directory.reportFailure(presenceExit.cause)
            return
          }
          const recorded = yield* directory.service
            .applyLocalProjection(characterId, presenceExit.value, pending)
            .pipe(
              Effect.as(true),
              Effect.catchTag("UnknownCharacter", () => Effect.succeed(false)),
              Effect.catchCause((cause) =>
                directory.reportFailure(cause).pipe(Effect.as(false)),
              ),
            )
          if (!recorded) return
          if (newCommit && pending) {
            yield* directory.publishProjection(characterId)
          }
          if (!pending && (newCommit || acknowledging)) {
            const refresh = directory.refresh()
            yield* acknowledging || wasPending === true
              ? Effect.delay(refresh, "250 millis")
              : refresh
          }
          lastCommit = commits
          wasPending = pending
        }),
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
        // A membership refresh can prune a local overlay. Re-project it only
        // when this activation has local scalar work; a peer directory hint must
        // reload the table without applying another tab's journal.
        yield* Effect.forkScoped(
          SubscriptionRef.changes(directory.service.state).pipe(
            Stream.runForEach(() =>
              Effect.flatMap(replica.scalarCommits, (commits) =>
                commits > 0 ? reconcile() : Effect.void,
              ),
            ),
          ),
        )
        yield* reconcile()
        yield* Effect.never.pipe(Effect.asVoid)
      }),
    )
  })
