import * as Effect from "effect/Effect"
import * as Queue from "effect/Queue"
import * as Scope from "effect/Scope"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as Y from "yjs"

/**
 * Transaction origin for updates that came *from* the event log (remote replay, boot
 * rehydration, or the echo of our own write). The bridge never writes these back,
 * which is what prevents feedback loops.
 */
const EVENTLOG_ORIGIN = Symbol.for("YjsEventLogBridge/eventlog")

/**
 * Applies an update read from the log. Call it from the update event's handler.
 * Yjs makes duplicate and out-of-order delivery safe: duplicates are no-ops and updates
 * with missing dependencies stay pending inside the doc until those arrive.
 */
export const applyFromLog = (doc: Y.Doc, update: Uint8Array) =>
  Y.applyUpdate(doc, update, EVENTLOG_ORIGIN)

export interface BridgeStats {
  /** Local Y updates captured from the doc. */
  readonly captured: number
  /** Local updates committed to the durable journal. */
  readonly persisted: number
  /** Captured but not yet durable (in-memory only, lost if the tab dies now). */
  readonly pendingDurable: number
  /** Updates from the log that changed the doc (duplicates don't count: Yjs ignores them). */
  readonly applied: number
  readonly lastError: string | undefined
}

export interface YjsEventLogBridge {
  readonly stats: SubscriptionRef.SubscriptionRef<BridgeStats>
}

/**
 * Binds a Y.Doc to an event log, without knowing anything about the log itself.
 *
 * Every local Y transaction becomes one incremental update, written in order by a
 * single fiber (no batching, so nothing waits in memory longer than one write).
 * On scope close the listener is removed, queued updates are flushed, and the doc is
 * destroyed.
 */
export const make = <E>(options: {
  readonly doc: Y.Doc
  readonly write: (update: Uint8Array) => Effect.Effect<void, E>
}): Effect.Effect<YjsEventLogBridge, never, Scope.Scope> =>
  Effect.gen(function* () {
    const stats = yield* SubscriptionRef.make<BridgeStats>({
      captured: 0,
      persisted: 0,
      pendingDurable: 0,
      applied: 0,
      lastError: undefined,
    })
    const queue = yield* Queue.unbounded<Uint8Array>()

    // Yjs calls back synchronously, outside any fiber; these updates are pure and sync.
    const onUpdate = (update: Uint8Array, origin: unknown) => {
      if (origin === EVENTLOG_ORIGIN) {
        Effect.runSync(
          SubscriptionRef.update(stats, (s) => ({
            ...s,
            applied: s.applied + 1,
          })),
        )
        return
      }
      Queue.offerUnsafe(queue, update)
      Effect.runSync(
        SubscriptionRef.update(stats, (s) => ({
          ...s,
          captured: s.captured + 1,
          pendingDurable: s.pendingDurable + 1,
        })),
      )
    }

    const persistOne = (update: Uint8Array) =>
      options.write(update).pipe(
        Effect.andThen(
          SubscriptionRef.update(stats, (s) => ({
            ...s,
            persisted: s.persisted + 1,
            pendingDurable: s.pendingDurable - 1,
          })),
        ),
        // Never silently drop: keep the error visible and retry the same update.
        Effect.tapError((error) =>
          SubscriptionRef.update(stats, (s) => ({
            ...s,
            lastError: String(error),
          })),
        ),
        Effect.retry({ times: 5 }),
        Effect.catchCause((cause) =>
          Effect.logError("Yjs update could not be persisted", cause).pipe(
            Effect.andThen(
              SubscriptionRef.update(stats, (s) => ({
                ...s,
                lastError: "update lost after retries; see console",
              })),
            ),
          ),
        ),
      )

    yield* Queue.take(queue).pipe(
      Effect.flatMap(persistOne),
      Effect.forever,
      Effect.forkScoped,
    )

    options.doc.on("update", onUpdate)
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        options.doc.off("update", onUpdate)
        const rest = yield* Queue.clear(queue)
        yield* Effect.forEach(rest, persistOne, { discard: true })
        options.doc.destroy()
      }),
    )

    return { stats }
  })
