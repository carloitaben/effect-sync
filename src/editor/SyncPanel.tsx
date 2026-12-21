import { useAtom, useAtomValue } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as Fiber from "effect/Fiber"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import { useCallback, useEffect, useState } from "react"
import { describeCause } from "../app/AppRuntime.ts"
import { request } from "../auth/serverApi.ts"
import type { SyncState } from "../character/CharacterReplica.ts"
import type { CharacterRuntime as Replica } from "../character/CharacterRuntime.ts"
import { SessionError } from "../replication/projection/ProjectionReadError.ts"
import { ProjectionRepairRequired } from "../replication/projection/ProjectionMaterializer.ts"

const STUCK_AFTER_MS = 10_000

/** Runs `f` now and every `ms` until unmount. */
export const usePolling = (
  f: () => void,
  ms: number,
  deps: ReadonlyArray<unknown>,
) =>
  useEffect(() => {
    f()
    const id = setInterval(f, ms)
    return () => clearInterval(id)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps)

const useNow = (ms: number) => {
  const [now, setNow] = useState(Date.now())
  usePolling(() => setNow(Date.now()), ms, [ms])
  return now
}

export const useNavigatorOnline = () => {
  const [online, setOnline] = useState(navigator.onLine)
  useEffect(() => {
    const events = Stream.merge(
      Stream.fromEventListener<Event>(window, "online", {
        capture: false,
        passive: false,
        bufferSize: 1,
      }),
      Stream.fromEventListener<Event>(window, "offline", {
        capture: false,
        passive: false,
        bufferSize: 1,
      }),
    )
    const fiber = Effect.runFork(
      events.pipe(
        Stream.runForEach(() => Effect.sync(() => setOnline(navigator.onLine))),
      ),
    )
    return () => {
      void Effect.runPromise(Fiber.interrupt(fiber))
    }
  }, [])
  return online
}

/**
 * Status reports transport and local pending uploads only. Incoming catch-up has
 * no watermark, so a connected transport cannot establish complete synchronization.
 */
export const labelOf = (sync: SyncState, now: number): string => {
  if (!sync.wantsOnline) return "offline (manual)"
  if (sync.connection !== "connected") return sync.connection
  if (sync.pending === undefined) return "connected, pending unknown"
  if (sync.pending === 0) return "connected, no pending uploads"
  const stuck =
    sync.lastProgressAt !== undefined &&
    now - sync.lastProgressAt > STUCK_AFTER_MS
  return stuck ? "stuck: uploads not draining" : "uploads pending"
}

export function SyncStatus({
  replica,
  accessAllowed = true,
}: {
  replica: Replica
  accessAllowed?: boolean
}) {
  const syncResult = useAtomValue(replica.sync)
  const docStatsResult = useAtomValue(replica.docStats)
  if (
    !AsyncResult.isSuccess(syncResult) ||
    !AsyncResult.isSuccess(docStatsResult)
  ) {
    return (
      <p
        role={
          AsyncResult.isFailure(syncResult) ||
          AsyncResult.isFailure(docStatsResult)
            ? "alert"
            : "status"
        }
      >
        {AsyncResult.isFailure(syncResult) ||
        AsyncResult.isFailure(docStatsResult)
          ? "Sync status unavailable."
          : "Loading sync status…"}
      </p>
    )
  }
  const sync = syncResult.value
  const docStats = docStatsResult.value
  const now = useNow(1000)
  const navigatorOnline = useNavigatorOnline()
  const label = labelOf(sync, now)
  return (
    <section className="status" data-testid="sync-status" data-state={label}>
      <b data-testid="sync-label">{label}</b>
      <span>navigator.onLine: {String(navigatorOnline)}</span>
      <span>transport: {sync.connection}</span>
      <span data-testid="pending">pending: {sync.pending ?? "?"}</span>
      {docStats.persistenceError !== undefined ||
      docStats.pendingDurable > 0 ? (
        <strong role="alert" data-testid="local-save-status">
          {docStats.persistenceError
            ? `NOT LOCALLY SAVED: ${docStats.persistenceError}`
            : `${docStats.pendingDurable} local update(s) not yet saved`}
        </strong>
      ) : null}
      <span data-testid="incoming-catch-up">incoming catch-up: unverified</span>
      {accessAllowed || sync.wantsOnline ? (
        <button
          data-testid="toggle-online"
          onClick={() =>
            Effect.runPromise(
              sync.wantsOnline ? replica.disconnect : replica.connect,
            )
          }
        >
          {sync.wantsOnline ? "Go offline" : "Go online"}
        </button>
      ) : (
        <span>Access required to sync</span>
      )}
    </section>
  )
}

interface Rejection {
  readonly publicKey: string
  readonly userId: string | null
  readonly entryCount: number
  readonly reason: string
  readonly attempts: number
}

export function DebugPanel({
  replica,
  serverUrl,
}: {
  replica: Replica
  serverUrl: string
}) {
  const debugResult = useAtomValue(replica.debug)
  const docStatsResult = useAtomValue(replica.docStats)
  const characterResult = useAtomValue(replica.character)
  const [rebuildResult, rebuild] = useAtom(replica.rebuildProjection)
  const rebuilding = AsyncResult.isWaiting(rebuildResult)
  const characterError = AsyncResult.isFailure(characterResult)
    ? Cause.squash(characterResult.cause)
    : undefined
  const rebuildError = AsyncResult.isFailure(rebuildResult)
    ? Cause.squash(rebuildResult.cause)
    : undefined
  const incompatible = [characterError, rebuildError].some(
    (error) =>
      error instanceof SessionError ||
      (error instanceof ProjectionRepairRequired &&
        error.reason === "schema-newer"),
  )
  const [rejections, setRejections] = useState<
    ReadonlyArray<Rejection> | string
  >([])
  const refreshRejections = useCallback(
    () =>
      Effect.runPromise(
        request(
          `${serverUrl}/sync/rejections?storeId=${encodeURIComponent(replica.storeId)}`,
        ).pipe(
          Effect.flatMap(
            Schema.decodeUnknownEffect(
              Schema.Array(
                Schema.Struct({
                  publicKey: Schema.String,
                  userId: Schema.NullOr(Schema.String),
                  entryCount: Schema.Finite,
                  reason: Schema.String,
                  attempts: Schema.Finite,
                }),
              ),
            ),
          ),
        ),
      ).then(
        (rows) => setRejections(rows),
        (e) => setRejections(`unavailable: ${e}`),
      ),
    [serverUrl, replica.storeId],
  )

  useEffect(() => {
    void refreshRejections()
  }, [refreshRejections])

  if (
    !AsyncResult.isSuccess(debugResult) ||
    !AsyncResult.isSuccess(docStatsResult)
  ) {
    return (
      <p
        role={
          AsyncResult.isFailure(debugResult) ||
          AsyncResult.isFailure(docStatsResult)
            ? "alert"
            : "status"
        }
      >
        {AsyncResult.isFailure(debugResult) ||
        AsyncResult.isFailure(docStatsResult)
          ? "Debug state unavailable."
          : "Loading debug state…"}
      </p>
    )
  }
  const debug = debugResult.value
  const docStats = docStatsResult.value

  return (
    <details className="debug" open>
      <summary>Debug</summary>
      <dl>
        <dt>user</dt>
        <dd>{replica.config.userId}</dd>
        <dt>identity (public key)</dt>
        <dd data-testid="identity">{debug.identityPublicKey}</dd>
        <dt>store</dt>
        <dd>{replica.storeId}</dd>
        <dt>server remote id</dt>
        <dd>{debug.remoteId ?? "unknown (never connected)"}</dd>
        <dt>journal entries (IndexedDB)</dt>
        <dd data-testid="journal-entries">{debug.journalEntries}</dd>
        <dt>Yjs updates</dt>
        <dd data-testid="yjs-stats">
          captured {docStats.captured}, durable {docStats.persisted}, in-memory
          only {docStats.pendingDurable}, applied from log {docStats.applied}
          {docStats.persistenceError
            ? ` — NOT LOCALLY SAVED: ${docStats.persistenceError}`
            : docStats.pendingDurable > 0
              ? " — local save pending"
              : ""}
        </dd>
      </dl>
      <h4>Recent events</h4>
      <ol className="events" data-testid="recent-events">
        {debug.recentEvents.map((e, i) => (
          <li key={i}>
            <code>{new Date(e.at).toISOString().slice(11, 19)}</code>{" "}
            <b>{e.source}</b> {e.event} {e.summary}
          </li>
        ))}
      </ol>
      <h4>Server-side rejections for this store</h4>
      {typeof rejections === "string" ? (
        <p>{rejections}</p>
      ) : (
        <ol data-testid="rejections">
          {rejections.map((r) => (
            <li key={r.publicKey}>
              {r.userId}: {r.entryCount} entries, refused {r.attempts}× —{" "}
              {r.reason}
            </li>
          ))}
        </ol>
      )}
      <h4>EventLog logs</h4>
      <pre className="logs">{debug.logs.join("\n")}</pre>
      <button onClick={() => void refreshRejections()}>
        Refresh server rejections
      </button>
      <button
        data-testid="rebuild-character-projection"
        disabled={rebuilding || incompatible}
        onClick={() => rebuild()}
      >
        {rebuilding
          ? "Rebuilding character projection…"
          : "Rebuild character projection"}
      </button>
      {AsyncResult.isFailure(rebuildResult) && (
        <p role="alert">
          Could not rebuild character projection:{" "}
          {describeCause(rebuildResult.cause)}
        </p>
      )}
    </details>
  )
}
