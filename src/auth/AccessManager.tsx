import { useAtom } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { useEffect, useState } from "react"
import * as Client from "./Client.ts"
import * as AuthState from "./State.ts"

const errorOf = (cause: Cause.Cause<unknown>) => {
  const error = Cause.squash(cause)
  return error instanceof Error ? error.message : String(error)
}

export function AccessManager(props: {
  readonly serverUrl: string
  readonly characterId: string
  readonly activeUserId: string
}) {
  const [usersResult, loadUsers] = useAtom(AuthState.atoms.users)
  const [changeResult, changeRole] = useAtom(AuthState.atoms.changeRole)
  const [removeResult, removeAccess] = useAtom(AuthState.atoms.removeAccess)
  const [selectedUser, setSelectedUser] = useState("")
  const [role, setRole] = useState<Client.GrantRole>("editor")

  useEffect(() => {
    loadUsers(props.serverUrl)
  }, [loadUsers, props.serverUrl])

  if (!AsyncResult.isSuccess(usersResult)) {
    const error = AsyncResult.isFailure(usersResult)
      ? errorOf(usersResult.cause)
      : undefined
    return (
      <section aria-label="Character access">
        <h3>Character access</h3>
        <p role={error ? "alert" : "status"}>
          {error ? `Could not load users: ${error}` : "Loading users…"}
        </p>
      </section>
    )
  }

  const members = usersResult.value.filter(
    (user) => user.id !== props.activeUserId,
  )
  const selected = members.find((user) => user.id === selectedUser)
  const pendingError = AsyncResult.isFailure(changeResult)
    ? errorOf(changeResult.cause)
    : undefined
  const removalError = AsyncResult.isFailure(removeResult)
    ? errorOf(removeResult.cause)
    : undefined

  return (
    <section aria-label="Character access">
      <h3>Character access</h3>
      <div className="row">
        <label>
          Existing user
          <select
            aria-label="Existing user"
            value={selectedUser}
            onChange={(event) => setSelectedUser(event.target.value)}
          >
            <option value="">Choose a user</option>
            {members.map((user) => (
              <option key={user.id} value={user.id}>
                {user.name} ({user.email})
              </option>
            ))}
          </select>
        </label>
        <label>
          Role
          <select
            aria-label="Access role"
            value={role}
            onChange={(event) =>
              setRole(event.target.value as Client.GrantRole)
            }
          >
            <option value="editor">Editor</option>
            <option value="viewer">Viewer</option>
          </select>
        </label>
        <button
          disabled={!selected}
          onClick={() => {
            if (!selected) return
            changeRole({
              serverUrl: props.serverUrl,
              characterId: props.characterId,
              userId: selected.id,
              role,
            })
          }}
        >
          Grant/update access
        </button>
        <button
          disabled={!selected}
          onClick={() => {
            if (!selected) return
            removeAccess({
              serverUrl: props.serverUrl,
              characterId: props.characterId,
              userId: selected.id,
            })
          }}
        >
          Remove access
        </button>
      </div>
      {pendingError && <p role="alert">{pendingError}</p>}
      {removalError && <p role="alert">{removalError}</p>}
      <p className="note">
        Access is enforced by the server. Changes made offline are not queued.
      </p>
    </section>
  )
}
