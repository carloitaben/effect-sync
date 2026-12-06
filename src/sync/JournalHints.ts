import * as Effect from "effect/Effect"
import type * as Option from "effect/Option"
import * as Queue from "effect/Queue"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"

/** Store-scoped invalidation hint. It never carries entries, names or credentials. */
const Hint = Schema.Struct({ type: Schema.Literal("journal") })
const decodeHint = Schema.decodeUnknownOption(Hint)

const channelName = (database: string) => `effect-eventlog-hints:${database}`

interface HintChannel<A, Message = unknown> {
  readonly post: (message: Message) => Effect.Effect<void>
  readonly messages: Stream.Stream<A>
}

/**
 * One channel listener and queue. The listener is attached when this effect
 * runs, before the consumer pulls the stream, so a message written between
 * construction and the first read is queued rather than lost. Without
 * `BroadcastChannel` this is inert.
 */
const makeHintChannel = <A, Message = unknown>(
  name: string,
  decode: (data: unknown) => Option.Option<A>,
): Effect.Effect<HintChannel<A, Message>, never, Scope.Scope> =>
  typeof BroadcastChannel !== "function"
    ? Effect.succeed({
        post: () => Effect.void,
        messages: Stream.empty as Stream.Stream<A>,
      })
    : Effect.acquireRelease(
        Effect.gen(function* () {
          const queue = yield* Queue.unbounded<A>()
          const channel = new BroadcastChannel(name)
          const onMessage = (event: MessageEvent) => {
            const decoded = decode(event.data)
            if (decoded._tag === "Some") Queue.offerUnsafe(queue, decoded.value)
          }
          channel.addEventListener("message", onMessage)
          return { channel, queue, onMessage }
        }),
        ({ channel, onMessage, queue }) =>
          Effect.sync(() => {
            channel.removeEventListener("message", onMessage)
            channel.close()
            Queue.shutdownUnsafe(queue)
          }),
      ).pipe(
        Effect.map(({ channel, queue }) => ({
          post: (message) =>
            Effect.sync(() => {
              try {
                channel.postMessage(message)
              } catch {
                // A closed channel belongs to a tab that is shutting down.
              }
            }),
          messages: Stream.fromQueue(queue),
        })),
      )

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
 * Receives durable-commit hints for one journal database. The channel and its
 * message listener are attached when this effect runs, before the consumer
 * pulls the stream, so a hint written between construction and the first
 * materialization scan is queued rather than lost.
 */
export const makeJournalHintStream = (
  database: string,
): Effect.Effect<Stream.Stream<void>, never, Scope.Scope> =>
  makeHintChannel(channelName(database), decodeHint).pipe(
    Effect.map(({ messages }) => messages.pipe(Stream.map(() => undefined))),
  )

/**
 * Content-free projection invalidation hint. Identifiers are limited to the
 * opaque resource store id and explicit opaque primary keys; never rows,
 * events, payloads, credentials, or user-authored key text.
 */
const ProjectionHint = Schema.Struct({
  type: Schema.Literal("projection"),
  storeId: Schema.String,
  keys: Schema.Record(Schema.String, Schema.Array(Schema.String)),
  all: Schema.Array(Schema.String),
})
export type ProjectionHintMessage = Schema.Schema.Type<typeof ProjectionHint>
const decodeProjectionHint = Schema.decodeUnknownOption(ProjectionHint)

const projectionChannelName = (database: string) =>
  `effect-projection-hints:${database}`

export type ProjectionHintChannel = HintChannel<
  ProjectionHintMessage,
  ProjectionHintMessage
>

/**
 * One channel object per projection instance owns both posting and listening,
 * so a tab never receives its own projection post. Cross-tab messages are
 * decoded and queued by the listener attached at construction; the receiver
 * only invalidates keys and never reposts or reconciles. Without
 * `BroadcastChannel` this is an inert no-op.
 */
export const makeProjectionHintChannel = (
  database: string,
): Effect.Effect<ProjectionHintChannel, never, Scope.Scope> =>
  makeHintChannel<ProjectionHintMessage, ProjectionHintMessage>(
    projectionChannelName(database),
    decodeProjectionHint,
  )
