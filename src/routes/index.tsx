import { RegistryProvider, useAtom, useAtomValue } from "@effect/atom-react"
import { createFileRoute, useNavigate } from "@tanstack/react-router"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import { Suspense, use, useEffect, useMemo, useRef, useState } from "react"
import { browser } from "react-dom"
import { AccessManager } from "../auth/AccessManager.tsx"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import * as AuthState from "../auth/State.ts"
import {
  bookmarkStoreIdFor,
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
} from "../bookmarks/Bookmarks.ts"
import { BookmarksPanel } from "../bookmarks/BookmarksPanel.tsx"
import { DirectoryQuery } from "../directory/Directory.ts"
import { DirectoryPanel } from "../directory/DirectoryPanel.tsx"
import { CharacterEditor } from "../editor/CharacterEditor.tsx"
import { PreferencesSettings } from "../editor/PreferencesSettings.tsx"
import { DebugPanel, SyncStatus } from "../editor/SyncPanel.tsx"
import {
  accountKey,
  replicaAtoms,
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

function describeCause(cause: Cause.Cause<unknown>) {
  const error = Cause.squash(cause)
  return error instanceof Error ? error.message : String(error)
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
                navigate({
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
              permission={permission}
              authenticated={isAuthenticated}
              sessionExpired={stateForServer._tag === "Expired"}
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

function DirectoryView(props: {
  account: { serverUrl: string; userId: string }
  selectedCharacterId: string
  query: typeof Route.useSearch extends (...args: never[]) => infer A
    ? A
    : never
  navigate: (query: Record<string, unknown>) => void
  select: (id: string) => void
}) {
  const client = useDirectory(props.account)
  if (AsyncResult.isFailure(client)) {
    return (
      <p role="alert">Directory unavailable: {describeCause(client.cause)}</p>
    )
  }
  if (client._tag !== "Success") return <p role="status">Loading directory…</p>
  return <LoadedDirectory {...props} runtime={client.value} />
}

function LoadedDirectory(props: {
  account: { serverUrl: string; userId: string }
  selectedCharacterId: string
  query: typeof Route.useSearch extends (...args: never[]) => infer A
    ? A
    : never
  navigate: (query: Record<string, unknown>) => void
  select: (id: string) => void
  runtime: import("../directory/Runtime.ts").DirectoryRuntime
}) {
  const { service } = props.runtime
  const [online, setOnline] = useState(navigator.onLine)
  const directory = useSubscriptionRef(service.state)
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
  const query = props.query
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
      query={query}
      status={status}
      pendingIDs={new Set(directory.pendingIds)}
      refresh={() => Effect.runFork(props.runtime.refresh())}
    />
  )
}

function LoadedDirectoryBookmarks(props: {
  account: { serverUrl: string; userId: string }
  selectedCharacterId: string
  query: typeof Route.useSearch extends (...args: never[]) => infer A
    ? A
    : never
  navigate: (query: Record<string, unknown>) => void
  select: (id: string) => void
  rows: ReadonlyArray<import("../directory/Directory.ts").DirectoryRow>
  status: import("../directory/DirectoryPanel.tsx").DirectoryViewStatus
  pendingIDs: ReadonlySet<string>
  refresh: () => void
}) {
  const bookmarks = replicaAtoms.bookmarks(props.account)
  const spaceId = bookmarkStoreIdFor(props.account.userId)
  const rows = useAtomValue(bookmarks.query(spaceId, ReadBookmarks)(undefined))
  const mutation = useMemo(
    () => bookmarks.mutation(spaceId, WriteBookmark),
    [bookmarks, spaceId],
  )
  const [writeResult, write] = useAtom(mutation)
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

function LoadedDirectoryBookmarksReady(props: {
  account: { serverUrl: string; userId: string }
  selectedCharacterId: string
  query: typeof Route.useSearch extends (...args: never[]) => infer A
    ? A
    : never
  navigate: (query: Record<string, unknown>) => void
  select: (id: string) => void
  rows: ReadonlyArray<import("../directory/Directory.ts").DirectoryRow>
  status: import("../directory/DirectoryPanel.tsx").DirectoryViewStatus
  pendingIDs: ReadonlySet<string>
  refresh: () => void
  bookmarks: ReadonlyMap<string, import("../bookmarks/Bookmarks.ts").Bookmark>
  setBookmark: (bookmark: import("../bookmarks/Bookmarks.ts").Bookmark) => void
  removeBookmark: (characterId: string) => void
  writeResult: import("effect/reactivity/AsyncResult").AsyncResult<
    void,
    unknown
  >
}) {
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
        bookmarkedIDs={new Set(props.bookmarks.keys())}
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
  readonly permission: PermissionStatus
  readonly authenticated: boolean
  readonly sessionExpired: boolean
  readonly canSignOut: boolean
  readonly ownerAccess: boolean
  readonly signOut: (serverUrl: string) => Promise<void>
}) {
  const { userId, characterId, serverUrl, permission } = props
  const result = useReplica(
    { userId, characterId, serverUrl },
    { permission, sessionExpired: props.sessionExpired },
  )
  const [nowOnline, setNowOnline] = useState(navigator.onLine)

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
        Stream.runForEach(() =>
          Effect.sync(() => setNowOnline(navigator.onLine)),
        ),
      ),
    )
    return () => {
      void Effect.runPromise(Fiber.interrupt(fiber))
    }
  }, [])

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
          }).pipe(Effect.ignoreCause)
    void Effect.runPromise(flush).then(
      () => void props.signOut(serverUrl),
      () => void props.signOut(serverUrl),
    )
  }

  const effectivePermission =
    result._tag === "Ready" ? result.permission : permission
  const blocked =
    effectivePermission._tag === "NoAccess" ||
    (effectivePermission._tag === "Member" &&
      effectivePermission.role === "viewer")

  if (result._tag === "Failed")
    return <pre className="error">Replica failed: {result.error}</pre>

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
          {!props.authenticated ? " — session not verified" : ""}
        </p>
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
      </div>
      <DebugPanel replica={result.replica} serverUrl={serverUrl} />
      {!nowOnline && (
        <p role="status">Sign out is unavailable while offline.</p>
      )}
    </div>
  )
}
