import * as Effect from "effect/Effect"
import { useEffect, useState } from "react"
import { DEV_USERS, type Role } from "../dev/fixtures.ts"
import { scheduleDiscard } from "../sync/BrowserPlatform.ts"
import type { Replica, SyncState } from "../sync/CharacterReplica.ts"
import { useSubscriptionRef } from "../sync/ReplicaRuntime.ts"
import { request } from "../sync/serverApi.ts"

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

const useNavigatorOnline = () => {
  const [online, setOnline] = useState(navigator.onLine)
  useEffect(() => {
    const update = () => setOnline(navigator.onLine)
    window.addEventListener("online", update)
    window.addEventListener("offline", update)
    return () => {
      window.removeEventListener("online", update)
      window.removeEventListener("offline", update)
    }
  }, [])
  return online
}

const ago = (now: number, at: number | undefined) =>
  at === undefined ? "never" : `${Math.round((now - at) / 1000)}s ago`

/**
 * Status derived only from real signals. "synchronized" requires an open transport AND
 * zero unacknowledged local entries; navigator.onLine is shown but never used for it.
 */
/**
 * Status derived only from real signals. "synchronized" requires an open transport AND
 * zero unacknowledged local entries; navigator.onLine is shown but never used for it.
 */
export const labelOf = (sync: SyncState, now: number): string => {
  if (!sync.wantsOnline) return "offline (manual)"
  if (sync.connection !== "connected") return sync.connection
  if (sync.pending === undefined) return "connected, pending unknown"
  if (sync.pending === 0) return "synchronized"
  const stuck =
    sync.lastProgressAt !== undefined &&
    now - sync.lastProgressAt > STUCK_AFTER_MS
  return stuck ? "stuck: uploads not draining" : "synchronizing"
}

export function SyncStatus({ replica }: { replica: Replica }) {
  const sync = useSubscriptionRef(replica.sync)
  const now = useNow(1000)
  const navigatorOnline = useNavigatorOnline()
  const label = labelOf(sync, now)
  return (
    <section className="status" data-testid="sync-status" data-state={label}>
      <b data-testid="sync-label">{label}</b>
      <span>navigator.onLine: {String(navigatorOnline)}</span>
      <span>transport: {sync.connection}</span>
      <span data-testid="pending">pending: {sync.pending ?? "?"}</span>
      <span data-testid="last-sync">
        last sync: {ago(now, sync.lastSyncAt)}
      </span>
      {sync.lastError && (
        <details className="error">
          <summary>last sync error {ago(now, sync.lastError.at)}</summary>
          <pre data-testid="last-error">{sync.lastError.message}</pre>
        </details>
      )}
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
  const debug = useSubscriptionRef(replica.debug)
  const docStats = useSubscriptionRef(replica.docStats)
  const [rejections, setRejections] = useState<Array<Rejection> | string>([])
  usePolling(
    () =>
      Effect.runPromise(
        request(
          `${serverUrl}/sync/rejections?storeId=${encodeURIComponent(replica.storeId)}`,
        ),
      ).then(
        (rows) => setRejections(rows as Array<Rejection>),
        (e) => setRejections(`unavailable: ${e}`),
      ),
    3000,
    [serverUrl, replica.storeId],
  )

  const setRole = (userId: string, role: Role) =>
    Effect.runPromise(
      request(`${serverUrl}/dev/permissions`, {
        method: "POST",
        body: { characterId: replica.config.characterId, userId, role },
      }),
    ).catch((e) => alert(String(e)))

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
          {docStats.lastError && <b> — {docStats.lastError}</b>}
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
      <h4>Dev controls</h4>
      <div className="row">
        {DEV_USERS.map((user) => (
          <span key={user}>
            {user}:{" "}
            <button onClick={() => setRole(user, "owner")}>owner</button>{" "}
            <button onClick={() => setRole(user, "viewer")}>viewer</button>
          </span>
        ))}
      </div>
      <button
        data-testid="discard-replica"
        onClick={() => {
          scheduleDiscard(replica.config)
          location.reload()
        }}
      >
        Discard local replica and reload
      </button>
    </details>
  )
}
