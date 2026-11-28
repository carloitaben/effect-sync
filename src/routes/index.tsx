import { RegistryProvider } from "@effect/atom-react"
import { createFileRoute, useNavigate } from "@tanstack/react-router"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import { Suspense, use, useRef, useState } from "react"
import { browser } from "react-dom"
import { DEV_CHARACTERS, DEV_USERS, Roles } from "../dev/fixtures.ts"
import {
  CharacterEditor,
  type PermissionStatus,
} from "../editor/CharacterEditor.tsx"
import { PreferencesSettings } from "../editor/PreferencesSettings.tsx"
import { DebugPanel, SyncStatus, usePolling } from "../editor/SyncPanel.tsx"
import { accountKey, useReplica } from "../sync/ReplicaRuntime.ts"
import { devLogin, request } from "../sync/serverApi.ts"

const DEFAULT_SERVER_URL =
  import.meta.env.VITE_SYNC_URL ?? "http://localhost:3001"
const CHARACTERS = DEV_CHARACTERS.map((c) => c.id)

export const Route = createFileRoute("/")({
  validateSearch: Schema.toStandardSchemaV1(
    Schema.Struct({
      user: Schema.optional(Schema.Literals(DEV_USERS)),
      character: Schema.optional(Schema.Literals(CHARACTERS)),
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
  use(browser("The selected account and character are read in the browser."))
  const search = Route.useSearch()
  const navigate = useNavigate({ from: "/" })
  const user = search.user ?? "alice"
  const character = search.character ?? "fox"
  const serverUrl = search.server ?? DEFAULT_SERVER_URL
  return (
    <RegistryProvider
      key={accountKey({ serverUrl, userId: user })}
      defaultIdleTTL={400}
    >
      <>
        <PreferencesSettings account={{ serverUrl, userId: user }} />
        <Suspense
          fallback={
            <p role="status" data-startup-stage="local">
              Opening local replica…
            </p>
          }
        >
          <>
            <header className="row">
              <label>
                User{" "}
                <select
                  data-testid="user"
                  value={user}
                  onChange={(e) =>
                    navigate({
                      search: { ...search, user: e.target.value as never },
                    })
                  }
                >
                  {DEV_USERS.map((u) => (
                    <option key={u}>{u}</option>
                  ))}
                </select>
              </label>
              <label>
                Character{" "}
                <select
                  data-testid="character"
                  value={character}
                  onChange={(e) =>
                    navigate({
                      search: { ...search, character: e.target.value as never },
                    })
                  }
                >
                  {CHARACTERS.map((c) => (
                    <option key={c}>{c}</option>
                  ))}
                </select>
              </label>
            </header>
            <p className="note">
              Identity selection is DEV ONLY and insecure: anyone can be anyone.
            </p>
            <Replica
              key={`${serverUrl}/${user}/${character}`}
              userId={user}
              characterId={character}
              serverUrl={serverUrl}
            />
          </>
        </Suspense>
      </>
    </RegistryProvider>
  )
}

/** The server's view of our role (authoritative, polled because it can be revoked). */
function useRole(serverUrl: string, userId: string, characterId: string) {
  const [permission, setPermission] = useState<PermissionStatus>({
    _tag: "Checking",
  })
  const [loggedIn, setLoggedIn] = useState(false)
  const loginPending = useRef(false)
  usePolling(
    () => {
      if (!loggedIn) {
        if (loginPending.current) return
        loginPending.current = true
        Effect.runPromise(devLogin(serverUrl, userId)).then(
          () => {
            loginPending.current = false
            setLoggedIn(true)
          },
          (error) => {
            loginPending.current = false
            setPermission({
              _tag: "Unavailable",
              error: describeError(error),
            })
          },
        )
        return
      }
      const lookup = request(`${serverUrl}/me`).pipe(
        Effect.flatMap(Schema.decodeUnknownEffect(Me)),
        Effect.map(
          (me) =>
            me.access.find((access) => access.characterId === characterId)
              ?.role,
        ),
      )
      Effect.runPromise(lookup).then(
        (role) =>
          setPermission(
            role === undefined
              ? { _tag: "NoAccess", refreshError: undefined }
              : { _tag: "Member", role, refreshError: undefined },
          ),
        (error) =>
          setPermission((previous) => {
            const message = describeError(error)
            if (previous._tag === "Checking") {
              return { _tag: "Unavailable", error: message }
            }
            if (previous._tag === "Unavailable") return previous
            return { ...previous, refreshError: message }
          }),
      )
    },
    5000,
    [serverUrl, userId, characterId, loggedIn],
  )
  return permission
}

const Me = Schema.Struct({
  access: Schema.Array(
    Schema.Struct({
      characterId: Schema.String,
      role: Schema.Literals(Roles),
    }),
  ),
})

const describeError = (error: unknown): string =>
  error instanceof Error ? error.message : String(error)

function Replica(props: {
  userId: string
  characterId: string
  serverUrl: string
}) {
  const { userId, characterId, serverUrl } = props
  const result = useReplica({ userId, characterId, serverUrl })
  const permission = useRole(serverUrl, userId, characterId)
  if (result._tag === "Failed")
    return <pre className="error">Replica failed: {result.error}</pre>
  const role =
    permission._tag === "Member"
      ? permission.role
      : permission._tag === "NoAccess"
        ? "not a member"
        : permission._tag === "Unavailable"
          ? `unavailable (${permission.error})`
          : "checking…"
  const refreshError =
    permission._tag === "Member" || permission._tag === "NoAccess"
      ? permission.refreshError
      : undefined
  return (
    <div className="layout">
      <div>
        <SyncStatus replica={result.replica} />
        <p className="note">
          server role: {role}
          {refreshError !== undefined && ` (refresh failed: ${refreshError})`}
        </p>
        <CharacterEditor replica={result.replica} permission={permission} />
      </div>
      <DebugPanel replica={result.replica} serverUrl={serverUrl} />
    </div>
  )
}
