import { RegistryProvider, useAtom, useAtomValue } from "@effect/atom-react"
import { createFileRoute, useNavigate } from "@tanstack/react-router"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import {
  Suspense,
  type ReactNode,
  use,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react"
import { browser } from "react-dom"
import { AccessManager } from "../auth/AccessManager.tsx"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import * as AuthState from "../auth/State.ts"
import { BookmarkRow, type Bookmark } from "../bookmarks/Bookmarks.ts"
import { BookmarksPanel } from "../bookmarks/BookmarksPanel.tsx"
import { useBookmarks } from "../bookmarks/useBookmarks.ts"
import { DirectoryQuery, type DirectoryRow } from "../directory/Directory.ts"
import {
  DirectoryPanel,
  type DirectoryViewStatus,
} from "../directory/DirectoryPanel.tsx"
import type { DirectoryRuntime, EditorAuthority } from "../directory/Runtime.ts"
import { CharacterEditor } from "../editor/CharacterEditor.tsx"
import { PreferencesSettings } from "../editor/PreferencesSettings.tsx"
import {
  DebugPanel,
  SyncStatus,
  useNavigatorOnline,
} from "../editor/SyncPanel.tsx"
import {
  accountKey,
  describeCause,
  useDirectory,
  useReplica,
  useSubscriptionRef,
} from "../sync/ReplicaRuntime.ts"

const DEFAULT_SERVER_URL =
  import.meta.env.VITE_SYNC_URL ?? "http://localhost:3001"

export const Route = createFileRoute("/")({
  validateSearch: Schema.toStandardSchemaV1(
    Schema.Struct({
      ...DirectoryQuery.fields,
      character: Schema.optional(Schema.String),
      /** Sync server override, so tests can run isolated servers. */
      server: Schema.optional(Schema.String),
    }),
  ),
  component: Home,
})

function Home() {
  return (
    <main>
      <h1>Character sync spike</h1>
      <p className="note">
        A local-first character editor with browser-based sync.
      </p>
      <Suspense
        fallback={
          <p role="status" data-startup-stage="browser">
            Opening local replica…
          </p>
        }
      >
        <RouteContent />
      </Suspense>
    </main>
  )
}

function RouteContent() {
  use(browser("The account and character are read in the browser."))
  const search = Route.useSearch()
  const navigate = useNavigate({ from: "/" })
  const serverUrl = search.server ?? DEFAULT_SERVER_URL
  const characterId = search.character ?? "fox"
  const state = useAtomValue(AuthState.authState)
  const authStateRef = useRef(state)
  authStateRef.current = state
  const [, checkSession] = useAtom(AuthState.atoms.checkSession)
  const [, signIn] = useAtom(AuthState.atoms.signIn, { mode: "promiseExit" })
  const [, signOut] = useAtom(AuthState.atoms.signOut, { mode: "promiseExit" })
  const [, remoteLogout] = useAtom(AuthState.atoms.remoteLogout)
  const [, markUnavailable] = useAtom(AuthState.atoms.markUnavailable)
  const [loginMessage, setLoginMessage] = useState<string>()
  const [logoutMessage, setLogoutMessage] = useState<string>()

  useEffect(() => {
    checkSession(serverUrl)
    const stopChannel = AuthState.subscribe((message) => {
      if (message.serverUrl !== serverUrl) return
      if (message._tag === "signed-out") remoteLogout(serverUrl)
      else checkSession(serverUrl)
    })
    const events = Stream.mergeAll(
      [
        Stream.fromEventListener<CustomEvent<{ serverUrl?: string }>>(
          window,
          "effect-sync:auth-required",
          { capture: false, passive: false, bufferSize: 8 },
        ),
        Stream.fromEventListener<CustomEvent<{ serverUrl?: string }>>(
          window,
          "effect-sync:auth-unavailable",
          { capture: false, passive: false, bufferSize: 8 },
        ),
        Stream.fromEventListener<CustomEvent<{ serverUrl?: string }>>(
          window,
          "effect-sync:auth-restored",
          { capture: false, passive: false, bufferSize: 8 },
        ),
      ],
      { concurrency: 3, bufferSize: 8 },
    )
    const fiber = Effect.runFork(
      events.pipe(
        Stream.runForEach((event) =>
          Effect.sync(() => {
            if (
              event.type === "effect-sync:auth-required" &&
              (event.detail?.serverUrl === undefined ||
                event.detail.serverUrl === serverUrl)
            ) {
              checkSession(serverUrl)
            } else if (event.type === "effect-sync:auth-unavailable") {
              markUnavailable(serverUrl)
              checkSession(serverUrl)
            } else if (
              event.type === "effect-sync:auth-restored" &&
              event.detail?.serverUrl === serverUrl &&
              authStateRef.current._tag === "Offline"
            ) {
              checkSession(serverUrl)
            }
          }),
        ),
      ),
    )
    return () => {
      stopChannel()
      void Effect.runPromise(Fiber.interrupt(fiber))
    }
  }, [checkSession, markUnavailable, remoteLogout, serverUrl])

  const stateForServer =
    "serverUrl" in state
      ? state.serverUrl === serverUrl
        ? state
        : undefined
      : state.account.serverUrl === serverUrl
        ? state
        : undefined

  const submitLogin = async (email: string, password: string) => {
    const exit = await signIn({ serverUrl, email, password })
    setLoginMessage(
      Exit.isFailure(exit) ? describeCause(exit.cause) : undefined,
    )
  }
  const submitLogout = async (url: string) => {
    const exit = await signOut(url)
    setLogoutMessage(
      Exit.isFailure(exit) ? describeCause(exit.cause) : undefined,
    )
  }

  if (stateForServer === undefined || stateForServer._tag === "Checking") {
    return (
      <p role="status" data-startup-stage="auth">
        Checking your session…
      </p>
    )
  }

  if (
    stateForServer._tag === "SignedOut" ||
    stateForServer._tag === "Unavailable"
  ) {
    return (
      <LoginForm
        defaultEmail=""
        error={loginMessage ?? stateForServer.error}
        onSubmit={submitLogin}
        onRetry={() => checkSession(serverUrl)}
      />
    )
  }

  const account = stateForServer.account
  const access = stateForServer.access
  const isAuthenticated = stateForServer._tag === "SignedIn"
  const canSignOut =
    stateForServer._tag === "SignedIn" || stateForServer._tag === "Expired"
  const cached = stateForServer._tag !== "SignedIn"
  const role = access.find((entry) => entry.characterId === characterId)?.role
  const permission: PermissionStatus =
    role === undefined
      ? { _tag: "NoAccess", refreshError: undefined }
      : { _tag: "Member", role, refreshError: undefined }
  const editorAuthority: EditorAuthority =
    stateForServer._tag === "SignedIn"
      ? { _tag: "Current", permission }
      : stateForServer._tag === "Expired"
        ? { _tag: "Expired", permission }
        : { _tag: "Cached", permission }

  return (
    <RegistryProvider
      key={`${accountKey({ serverUrl, userId: account.user.id })}/${stateForServer._tag === "SignedIn" ? stateForServer.sessionId : "cached"}`}
      defaultIdleTTL={400}
    >
      <>
        <PreferencesSettings account={{ serverUrl, userId: account.user.id }} />
        <Suspense
          fallback={
            <p role="status" data-startup-stage="local">
              Opening local replica…
            </p>
          }
        >
          <>
            <header className="row">
              <span>
                Account: <b>{account.user.name}</b>
                {cached && " (offline identity)"}
              </span>
              <label>
                Character <span data-testid="character">{characterId}</span>
              </label>
            </header>
            <DirectoryView
              account={{ serverUrl, userId: account.user.id }}
              selectedCharacterId={characterId}
              query={search}
              navigate={(query) => {
                const keys = [
                  "search",
                  "status",
                  "isArchived",
                  "sort",
                  "direction",
                ]
                const changed = keys.filter(
                  (key) => query[key] !== search[key as keyof typeof search],
                )
                const replace = changed.length === 1 && changed[0] === "search"
                void navigate({
                  search: { ...search, ...query },
                  replace,
                  resetScroll: false,
                })
              }}
              select={(id) =>
                navigate({ search: { ...search, character: id } })
              }
            />
            {stateForServer._tag === "Offline" && (
              <p role="status" className="note">
                Server unavailable. Editing the cached account offline.
              </p>
            )}
            {stateForServer._tag === "Expired" && (
              <LoginForm
                defaultEmail={account.user.email}
                error={loginMessage ?? stateForServer.error}
                onSubmit={submitLogin}
                onRetry={() => checkSession(serverUrl)}
              />
            )}
            {logoutMessage && (
              <p role="alert">Sign out failed: {logoutMessage}</p>
            )}
            <Replica
              key={`${serverUrl}/${account.user.id}/${characterId}`}
              userId={account.user.id}
              characterId={characterId}
              serverUrl={serverUrl}
              authority={editorAuthority}
              ownerAccess={
                isAuthenticated &&
                permission._tag === "Member" &&
                permission.role === "owner"
              }
              canSignOut={canSignOut}
              signOut={submitLogout}
            />
          </>
        </Suspense>
      </>
    </RegistryProvider>
  )
}

type DirectoryViewProps = {
  account: { serverUrl: string; userId: string }
  selectedCharacterId: string
  query: ReturnType<typeof Route.useSearch>
  navigate: (query: Record<string, unknown>) => void
  select: (id: string) => void
}

function DirectoryView(props: DirectoryViewProps) {
  const client = useDirectory(props.account)
  if (AsyncResult.isFailure(client)) {
    return (
      <p role="alert">Directory unavailable: {describeCause(client.cause)}</p>
    )
  }
  if (client._tag !== "Success") return <p role="status">Loading directory…</p>
  return <LoadedDirectory {...props} runtime={client.value} />
}

function LoadedDirectory(
  props: DirectoryViewProps & {
    runtime: DirectoryRuntime
  },
) {
  const { service } = props.runtime
  const online = useNavigatorOnline()
  const directory = useSubscriptionRef(service.state)
  const pendingIDs = useMemo(
    () => new Set(directory.pendingIds),
    [directory.pendingIds],
  )
  const status = !online
    ? { _tag: "Offline" as const }
    : directory.loading
      ? { _tag: "Refreshing" as const }
      : directory.error
        ? { _tag: "Error" as const, message: directory.error._tag }
        : { _tag: "Online" as const }
  return (
    <LoadedDirectoryBookmarks
      {...props}
      rows={directory.rows}
      status={status}
      pendingIDs={pendingIDs}
      refresh={() => Effect.runFork(props.runtime.refresh())}
    />
  )
}

type DirectoryBookmarksProps = DirectoryViewProps & {
  rows: ReadonlyArray<DirectoryRow>
  status: DirectoryViewStatus
  pendingIDs: ReadonlySet<string>
  refresh: () => void
}

function LoadedDirectoryBookmarks(props: DirectoryBookmarksProps) {
  const { rows, writeResult, write } = useBookmarks(props.account)
  if (!AsyncResult.isSuccess(rows)) {
    return (
      <>
        {AsyncResult.isFailure(rows) ? (
          <p role="alert">
            Could not open bookmarks: {describeCause(rows.cause)}
          </p>
        ) : (
          <p role="status">Loading bookmarks…</p>
        )}
        <DirectoryPanel
          rows={props.rows}
          query={props.query}
          onQueryChange={props.navigate}
          onSelect={props.select}
          selectedCharacterId={props.selectedCharacterId}
          pendingIDs={props.pendingIDs}
          viewStatus={props.status}
          onRefresh={props.refresh}
        />
      </>
    )
  }
  return (
    <LoadedDirectoryBookmarksReady
      {...props}
      bookmarks={rows.value}
      setBookmark={(bookmark) => write(BookmarkRow.set(bookmark).payload)}
      removeBookmark={(id) => write(BookmarkRow.remove(id).payload)}
      writeResult={writeResult}
    />
  )
}

function LoadedDirectoryBookmarksReady(
  props: DirectoryBookmarksProps & {
    bookmarks: ReadonlyMap<string, Bookmark>
    setBookmark: (bookmark: Bookmark) => void
    removeBookmark: (characterId: string) => void
    writeResult: AsyncResult.AsyncResult<void, unknown>
  },
) {
  const bookmarkedIDs = useMemo(
    () => new Set(props.bookmarks.keys()),
    [props.bookmarks],
  )
  return (
    <>
      {AsyncResult.isFailure(props.writeResult) && (
        <p role="alert">
          Could not save or remove bookmark:{" "}
          {describeCause(props.writeResult.cause)}
        </p>
      )}
      <DirectoryPanel
        rows={props.rows}
        query={props.query}
        onQueryChange={(next) => props.navigate(next)}
        onSelect={props.select}
        onRefresh={props.refresh}
        selectedCharacterId={props.selectedCharacterId}
        pendingIDs={props.pendingIDs}
        viewStatus={props.status}
        bookmarkedIDs={bookmarkedIDs}
        onBookmark={(characterId) => {
          if (props.bookmarks.has(characterId)) {
            props.removeBookmark(characterId)
          } else {
            props.setBookmark({ characterId, createdAt: new Date() })
          }
        }}
      />
      <BookmarksPanel
        account={props.account}
        rows={props.rows}
        onSelect={props.select}
      />
    </>
  )
}

function LoginForm(props: {
  readonly defaultEmail: string
  readonly error: string | undefined
  readonly onSubmit: (email: string, password: string) => Promise<void> | void
  readonly onRetry: () => void
}) {
  const [email, setEmail] = useState(props.defaultEmail)
  const [password, setPassword] = useState("")
  return (
    <section aria-label="Sign in" className="login">
      <h2>Sign in</h2>
      <form
        onSubmit={(event) => {
          event.preventDefault()
          void props.onSubmit(email, password)
        }}
      >
        <label>
          Email
          <input
            aria-label="Email"
            type="email"
            autoComplete="username"
            required
            value={email}
            onChange={(event) => setEmail(event.target.value)}
          />
        </label>
        <label>
          Password
          <input
            aria-label="Password"
            type="password"
            autoComplete="current-password"
            required
            value={password}
            onChange={(event) => setPassword(event.target.value)}
          />
        </label>
        <button type="submit">Sign in</button>{" "}
        <button type="button" onClick={props.onRetry}>
          Check session
        </button>
      </form>
      {props.error && <p role="alert">{props.error}</p>}
    </section>
  )
}

function Replica(props: {
  readonly userId: string
  readonly characterId: string
  readonly serverUrl: string
  readonly authority: EditorAuthority
  readonly canSignOut: boolean
  readonly ownerAccess: boolean
  readonly signOut: (serverUrl: string) => Promise<void>
}) {
  const { userId, characterId, serverUrl, authority } = props
  const result = useReplica({ userId, characterId, serverUrl }, authority)
  const nowOnline = useNavigatorOnline()

  const logout = () => {
    if (!navigator.onLine) return
    const flush =
      result._tag !== "Ready"
        ? Effect.void
        : Effect.gen(function* () {
            const pending = yield* result.replica.countPending
            if (pending === undefined || pending === 0) return
            yield* result.replica.connect
            yield* Stream.runHead(
              result.replica.syncChanges.pipe(
                Stream.filter((sync) => sync.pending === 0),
              ),
            ).pipe(Effect.timeout("2 seconds"))
          }).pipe(
            Effect.ensuring(result.replica.pause.pipe(Effect.ignoreCause)),
            Effect.ignoreCause,
          )
    void Effect.runPromise(flush).then(
      () => void props.signOut(serverUrl),
      () => void props.signOut(serverUrl),
    )
  }

  const effectivePermission =
    result._tag === "Ready" ? result.permission : authority.permission
  const blocked =
    effectivePermission._tag === "NoAccess" ||
    (effectivePermission._tag === "Member" &&
      effectivePermission.role === "viewer")

  if (result._tag === "Failed")
    return <pre className="error">Replica failed: {result.error}</pre>

  if (effectivePermission._tag === "NoAccess") {
    // No access hides the editor and debug surfaces entirely; the native modal
    // dialog is the only remaining focus target.
    return (
      <AccessDialog title="Character access unavailable" dismissible={false}>
        <p>You no longer have permission to access this character.</p>
        {props.canSignOut && (
          <button disabled={!nowOnline} onClick={logout}>
            Sign out
          </button>
        )}
      </AccessDialog>
    )
  }

  const resetting = result._tag === "Ready" && result.resetting
  const downgraded = result._tag === "Ready" && result.downgraded

  return (
    <div className="layout">
      <div>
        <SyncStatus
          replica={result.replica}
          accessAllowed={result.accessAllowed}
        />
        {props.canSignOut && (
          <button disabled={!nowOnline} onClick={logout}>
            Sign out
          </button>
        )}
        <p className="note">
          server role:{" "}
          {effectivePermission._tag === "Member"
            ? effectivePermission.role
            : "no access"}
          {blocked ? " — read only" : ""}
          {authority._tag !== "Current" ? " — session not verified" : ""}
        </p>
        {downgraded && (
          <AccessDialog title="Editor access revoked" dismissible>
            <p>You no longer have permission to access this character.</p>
            <p>
              This browser's pending edits were discarded. You now have
              read-only access.
            </p>
          </AccessDialog>
        )}
        {result._tag === "Ready" && result.resetFailed && (
          <p role="alert" data-testid="access-reset-failed">
            Could not finish resetting this browser's copy yet. It will retry
            when access updates.
          </p>
        )}
        {resetting ? (
          // Never render the old generation's content while its replacement
          // is being rebuilt.
          <p role="status" data-testid="access-resetting">
            Updating access…
          </p>
        ) : (
          <>
            <CharacterEditor
              replica={result.replica}
              permission={effectivePermission}
              account={{ serverUrl, userId }}
            />
            {props.ownerAccess &&
              effectivePermission._tag === "Member" &&
              effectivePermission.role === "owner" && (
                <AccessManager
                  serverUrl={serverUrl}
                  characterId={characterId}
                  activeUserId={userId}
                />
              )}
          </>
        )}
      </div>
      {!resetting && (
        <DebugPanel replica={result.replica} serverUrl={serverUrl} />
      )}
      {!nowOnline && (
        <p role="status">Sign out is unavailable while offline.</p>
      )}
    </div>
  )
}

/**
 * Native dialog element, never a `role="dialog"` substitute.
 *
 * It is rendered with `show()` rather than `showModal()`: both notices appear
 * while the directory and the accepted read-only editor must stay usable, and
 * a focus-trapping modal would intercept those controls. The element is still
 * a real dialog (not a role attribute), receives focus, and dismissible
 * notices close on Escape or Dismiss.
 */
function AccessDialog(props: {
  readonly title: string
  readonly dismissible: boolean
  readonly children: ReactNode
}) {
  const ref = useRef<HTMLDialogElement>(null)
  const [closed, setClosed] = useState(false)
  useEffect(() => {
    const dialog = ref.current
    if (dialog === null || dialog.open) return
    // Non-modal so the read-only directory and editor stay usable behind the
    // notice; focus still moves here and Escape dismisses informational ones.
    dialog.show()
    dialog.focus()
  }, [])
  if (closed) return null
  return (
    <dialog
      ref={ref}
      tabIndex={-1}
      aria-labelledby="access-dialog-title"
      onCancel={(event) => {
        event.preventDefault()
        if (props.dismissible) setClosed(true)
      }}
      onKeyDown={(event) => {
        if (event.key === "Escape" && props.dismissible) {
          event.preventDefault()
          setClosed(true)
        }
      }}
    >
      <h2 id="access-dialog-title">{props.title}</h2>
      {props.children}
      {props.dismissible && (
        <p>
          <button type="button" onClick={() => setClosed(true)}>
            Dismiss
          </button>
        </p>
      )}
    </dialog>
  )
}
