import * as Effect from "effect/Effect"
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
        Effect.sync(() => {
          const channel = new BroadcastChannel(channelName(database))
          const messages = Stream.fromEventListener<MessageEvent>(
            channel,
            "message",
            {
              capture: false,
              passive: false,
              bufferSize: 16,
            },
          ).pipe(
            Stream.filter((event) => decodeHint(event.data)._tag === "Some"),
            Stream.map(() => undefined),
          )
          return { channel, messages }
        }),
        ({ channel }) => Effect.sync(() => channel.close()),
      ).pipe(Effect.map(({ messages }) => messages))
