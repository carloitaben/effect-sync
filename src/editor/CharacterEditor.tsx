import * as Effect from "effect/Effect"
import * as Option from "effect/Option"
import { useEffect, useRef, useState } from "react"
import {
  type Character,
  CharacterStatus,
  type DocumentField,
} from "../character/Character.ts"
import type { Role } from "../dev/fixtures.ts"
import type { Replica } from "../sync/CharacterReplica.ts"
import { useSubscriptionRef } from "../sync/ReplicaRuntime.ts"
import { bindTextarea } from "../sync/textareaBinding.ts"

export type PermissionStatus =
  | { readonly _tag: "Checking" }
  | {
      readonly _tag: "Member"
      readonly role: Role
      readonly refreshError: string | undefined
    }
  | {
      readonly _tag: "NoAccess"
      readonly refreshError: string | undefined
    }
  | { readonly _tag: "Unavailable"; readonly error: string }

const run = (effect: Effect.Effect<unknown, unknown>) =>
  Effect.runPromise(effect).catch((error) =>
    console.error("write failed", error),
  )

export function CharacterEditor({
  replica,
  permission,
}: {
  replica: Replica
  permission: PermissionStatus
}) {
  const character = useSubscriptionRef(replica.character)
  if (Option.isNone(character)) {
    return (
      <p data-testid="no-character">
        No local copy yet. Waiting for the first sync…
      </p>
    )
  }
  const c = character.value
  const warning =
    permission._tag === "NoAccess"
      ? "not a member"
      : permission._tag === "Member" && permission.role !== "owner"
        ? permission.role
        : undefined
  const readOnly = permission._tag !== "Member" || permission.role === "viewer"
  const patch = (fields: Partial<Omit<Character, "id">>) =>
    !readOnly && run(replica.patch(fields))
  return (
    <form className="editor" onSubmit={(e) => e.preventDefault()}>
      {warning !== undefined && (
        <p className="warn">
          You are <b>{warning}</b> here. This replica is read-only.
        </p>
      )}
      <label>
        Name
        <LwwInput
          testId="name"
          value={c.name}
          disabled={readOnly}
          onChange={(name) => patch({ name })}
        />
      </label>
      <label>
        Species
        <LwwInput
          testId="species"
          value={c.species}
          disabled={readOnly}
          onChange={(species) => patch({ species })}
        />
      </label>
      <label>
        Status
        <select
          data-testid="status"
          value={c.status}
          disabled={readOnly}
          onChange={(e) =>
            patch({ status: e.target.value as Character["status"] })
          }
        >
          {CharacterStatus.literals.map((status) => (
            <option key={status}>{status}</option>
          ))}
        </select>
      </label>
      <label className="row">
        <input
          data-testid="archived"
          type="checkbox"
          checked={c.isArchived}
          disabled={readOnly}
          onChange={(e) => patch({ isArchived: e.target.checked })}
        />
        Archived
      </label>
      <CollaborativeTextarea
        replica={replica}
        field="bio"
        label="Biography"
        rows={3}
        disabled={readOnly}
      />
      <CollaborativeTextarea
        replica={replica}
        field="backstory"
        label="Backstory"
        rows={8}
        disabled={readOnly}
      />
    </form>
  )
}

/**
 * A scalar input. Every keystroke is one LWW patch. While focused, the input keeps the
 * user's draft; remote values show up when it is not being edited.
 */
function LwwInput(props: {
  testId: string
  value: string
  disabled: boolean
  onChange: (value: string) => void
}) {
  const [draft, setDraft] = useState(props.value)
  const focused = useRef(false)
  useEffect(() => {
    if (!focused.current) setDraft(props.value)
  }, [props.value])
  return (
    <input
      data-testid={props.testId}
      value={draft}
      disabled={props.disabled}
      onFocus={() => (focused.current = true)}
      onBlur={() => {
        focused.current = false
        setDraft(props.value)
      }}
      onChange={(e) => {
        setDraft(e.target.value)
        props.onChange(e.target.value)
      }}
    />
  )
}

function CollaborativeTextarea(props: {
  replica: Replica
  field: DocumentField
  label: string
  rows: number
  disabled: boolean
}) {
  const ref = useRef<HTMLTextAreaElement>(null)
  useEffect(
    () => bindTextarea(ref.current!, props.replica.doc.getText(props.field)),
    [props.replica, props.field],
  )
  return (
    <label>
      {props.label} <small>(Yjs)</small>
      <textarea
        ref={ref}
        data-testid={props.field}
        rows={props.rows}
        disabled={props.disabled}
      />
    </label>
  )
}
