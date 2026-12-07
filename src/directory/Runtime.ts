import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import type { ReplicaPlatform } from "../replication/ReplicaPlatform.ts"
import type { SyncState } from "../sync/CharacterReplica.ts"
import type { CharacterRuntime } from "../sync/CharacterRuntime.ts"
import type { AccountKey } from "../sync/ReplicaRuntime.ts"
import * as DirectoryClient from "./Client.ts"
import * as LocalProjection from "./LocalProjection.ts"

const ProjectionHint = Schema.Struct({
  type: Schema.Literal("directory-projection"),
  characterId: Schema.String,
})
const decodeHint = Schema.decodeUnknownOption(ProjectionHint)
const channelName = (account: AccountKey) =>
  `effect-directory:${new URL(account.serverUrl).toString().replace(/\/+$/, "")}:${account.userId}`

export const makeDirectoryRuntime = (
  account: AccountKey,
  platform: Pick<ReplicaPlatform, "persistent" | "journal">,
) =>
  Effect.gen(function* () {
    const service = yield* DirectoryClient.makeClientDirectory(account).pipe(
      Effect.provide(platform.persistent),
    )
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
      const state = yield* SubscriptionRef.get(service.state)
      const result = yield* reader
        .read(
          characterId,
          DirectoryClient.snapshotCharacter(state, characterId),
        )
        .pipe(Effect.tapError(reportFailure))
      if (result._tag === "Cached") {
        yield* service
          .applyLocalProjection(
            characterId,
            result.character,
            result.pendingScalar,
          )
          .pipe(Effect.tapError(reportFailure))
      }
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
              Stream.map((hint) => hint.value.characterId),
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
        hints.pipe(Stream.runForEach((id) => project(id).pipe(Effect.ignore))),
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
      reader,
      refresh,
      project,
      reportFailure,
      publishProjection,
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
  "reader" | "service" | "reportFailure" | "publishProjection" | "refresh"
>
type ActiveCharacterBindingReplica = Pick<
  CharacterRuntime,
  "scalarCommits" | "scalarCommitChanges"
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
          const state = yield* SubscriptionRef.get(directory.service.state)
          const projection = yield* directory.reader
            .read(
              characterId,
              DirectoryClient.snapshotCharacter(state, characterId),
            )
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
