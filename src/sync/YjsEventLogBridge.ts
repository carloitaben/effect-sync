import * as Cause from "effect/Cause"
import * as Duration from "effect/Duration"
import * as Effect from "effect/Effect"
import * as Fiber from "effect/Fiber"
import * as Option from "effect/Option"
import * as Queue from "effect/Queue"
import * as Schedule from "effect/Schedule"
import * as Scope from "effect/Scope"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as Y from "yjs"

const EVENTLOG_ORIGIN = Symbol.for("YjsEventLogBridge/eventlog")

export const applyFromLog = (doc: Y.Doc, update: Uint8Array) =>
  Y.applyUpdate(doc, update, EVENTLOG_ORIGIN)

export interface BridgeStats {
  readonly captured: number
  readonly persisted: number
  readonly pendingDurable: number
  readonly applied: number
  readonly persistenceError: string | undefined
}

export interface YjsEventLogBridge {
  readonly stats: SubscriptionRef.SubscriptionRef<BridgeStats>
}

const retrySchedule = Schedule.exponential("100 millis").pipe(
  Schedule.modifyDelay(({ duration }) =>
    Effect.succeed(
      Duration.millis(Math.min(Duration.toMillis(duration), 10_000)),
    ),
  ),
)

export const make = <E>(options: {
  readonly doc: Y.Doc
  readonly write: (update: Uint8Array) => Effect.Effect<void, E>
}): Effect.Effect<YjsEventLogBridge, never, Scope.Scope> =>
  Effect.gen(function* () {
    const context = yield* Effect.context<never>()
    const stats = yield* SubscriptionRef.make<BridgeStats>({
      captured: 0,
      persisted: 0,
      pendingDurable: 0,
      applied: 0,
      persistenceError: undefined,
    })
    const queue = yield* Queue.unbounded<Uint8Array>()
    let active: Uint8Array | undefined

    const onUpdate = (update: Uint8Array, origin: unknown) => {
      if (origin === EVENTLOG_ORIGIN) {
        Effect.runSyncWith(context)(
          SubscriptionRef.update(stats, (s) => ({
            ...s,
            applied: s.applied + 1,
          })),
        )
        return
      }
      Queue.offerUnsafe(queue, update)
      Effect.runSyncWith(context)(
        SubscriptionRef.update(stats, (s) => ({
          ...s,
          captured: s.captured + 1,
          pendingDurable: s.pendingDurable + 1,
        })),
      )
    }

    const acknowledge = () =>
      Effect.uninterruptible(
        Effect.sync(() => {
          active = undefined
        }).pipe(
          Effect.andThen(
            SubscriptionRef.update(stats, (s) => ({
              ...s,
              persisted: s.persisted + 1,
              pendingDurable: s.pendingDurable - 1,
              persistenceError: undefined,
            })),
          ),
        ),
      )

    const persistOne = (update: Uint8Array) =>
      options.write(update).pipe(
        Effect.tapError((error) =>
          SubscriptionRef.update(stats, (s) => ({
            ...s,
            persistenceError: String(error),
          })),
        ),
        Effect.tap(acknowledge),
      )

    const worker = yield* Effect.gen(function* () {
      while (true) {
        const update = yield* Queue.take(queue)
        active = update
        yield* persistOne(update).pipe(Effect.retry(retrySchedule))
      }
    }).pipe(
      Effect.catchCauseIf(
        (cause) => !Cause.hasInterrupts(cause),
        (cause) =>
          SubscriptionRef.update(stats, (s) => ({
            ...s,
            persistenceError: Cause.pretty(cause),
          })).pipe(Effect.andThen(Effect.failCause(cause))),
      ),
      Effect.forkScoped,
    )

    options.doc.on("update", onUpdate)
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        options.doc.off("update", onUpdate)
        const flush = Effect.gen(function* () {
          while (true) {
            let update = active
            if (update === undefined) {
              const queued = yield* Queue.poll(queue)
              update = Option.getOrUndefined(queued)
            }
            if (update === undefined) return
            active = update
            yield* persistOne(update)
          }
        }).pipe(Effect.retry(retrySchedule))
        // The deadline covers interruption of the active write and the final flush.
        // Writes must be interruptible; no Effect can bound an uninterruptible write.
        yield* Fiber.interrupt(worker).pipe(
          Effect.andThen(flush),
          Effect.timeout("2 seconds"),
          Effect.catchCause((cause) =>
            Effect.logError(
              "Yjs updates remain unsaved when the bridge closes",
              cause,
            ).pipe(
              Effect.andThen(
                SubscriptionRef.update(stats, (s) => ({
                  ...s,
                  persistenceError: s.persistenceError ?? Cause.pretty(cause),
                })),
              ),
            ),
          ),
        )
        options.doc.destroy()
      }),
    )

    return { stats }
  })
