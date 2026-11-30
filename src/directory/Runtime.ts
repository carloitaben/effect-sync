import * as Effect from "effect/Effect"
import * as Schedule from "effect/Schedule"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import type { ReplicaPlatform } from "../sync/CharacterReplica.ts"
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
      const result = yield* reader
        .read(characterId)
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
              Stream.filter((event) => decodeHint(event.data)._tag === "Some"),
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
