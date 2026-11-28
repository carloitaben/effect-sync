import * as Effect from "effect/Effect"
import * as Option from "effect/Option"
import * as Queue from "effect/Queue"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"

/** Store-scoped invalidation hint. It never carries entries, names or credentials. */
const Hint = Schema.Struct({ type: Schema.Literal("journal") })
const decodeHint = Schema.decodeUnknownOption(Hint)

const channelName = (database: string) => `effect-eventlog-hints:${database}`

export const makeJournalHintPoster = (
  database: string,
): Effect.Effect<Effect.Effect<void>, never, Scope.Scope> =>
  typeof BroadcastChannel !== "function"
    ? Effect.succeed(Effect.void)
    : Effect.acquireRelease(
        Effect.sync(() => new BroadcastChannel(channelName(database))),
        (channel) => Effect.sync(() => channel.close()),
      ).pipe(
        Effect.map((channel) =>
          Effect.sync(() => {
            try {
              channel.postMessage({ type: "journal" })
            } catch {
              // A closed channel belongs to a tab that is shutting down.
            }
          }),
        ),
      )

/**
 * Receives durable-commit hints for one journal database. It starts listening
 * when the replica scope opens, so a hint during initial replay is not lost.
 */
export const makeJournalHintStream = (
  database: string,
): Effect.Effect<Stream.Stream<void>, never, Scope.Scope> =>
  typeof BroadcastChannel !== "function"
    ? Effect.succeed(Stream.empty as Stream.Stream<void>)
    : Effect.acquireRelease(
        Effect.gen(function* () {
          const channel = new BroadcastChannel(channelName(database))
          const queue = yield* Queue.unbounded<void>()
          const onMessage = (event: MessageEvent) => {
            if (Option.isSome(decodeHint(event.data))) {
              Queue.offerUnsafe(queue, undefined)
            }
          }
          channel.addEventListener("message", onMessage)
          return { channel, queue, onMessage }
        }),
        ({ channel, onMessage }) =>
          Effect.sync(() => {
            channel.removeEventListener("message", onMessage)
            channel.close()
          }),
      ).pipe(Effect.map(({ queue }) => Stream.fromQueue(queue)))
