import { useAtom, useAtomValue } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schema from "effect/Schema"
import { useEffect, useRef, useState } from "react"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import {
  type Character,
  CharacterStatus,
  type DocumentField,
} from "../character/Character.ts"
import { OutfitId } from "../character/Outfit.ts"
import type { CharacterRuntime } from "../sync/CharacterRuntime.ts"
import { replicaAtoms, type AccountKey } from "../sync/ReplicaRuntime.ts"
import { bindTextarea } from "../sync/textareaBinding.ts"

const run = (effect: Effect.Effect<unknown, unknown>) =>
  Effect.runPromise(effect).catch((error) =>
    console.error("write failed", error),
  )

export function CharacterEditor({
  replica,
  permission,
  account,
}: {
  replica: CharacterRuntime
  permission: PermissionStatus
  account: AccountKey
}) {
  const character = useAtomValue(replica.character)
  if (!AsyncResult.isSuccess(character)) {
    if (AsyncResult.isFailure(character)) {
      return (
        <p role="alert">
          Could not read character: {describeWriteFailure(character.cause)}
        </p>
      )
    }
    return (
      <p data-testid="no-character">
        No local copy yet. Waiting for the first sync…
      </p>
    )
  }
  if (Option.isNone(character.value)) {
    return (
      <p data-testid="no-character">
        No local copy yet. Waiting for the first sync…
      </p>
    )
  }
  const c = character.value.value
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
      <BookmarkToggle account={account} characterId={c.id} />
      <OutfitPanel replica={replica} readOnly={readOnly} />
    </form>
  )
}

function BookmarkToggle({
  account,
  characterId,
}: {
  account: AccountKey
  characterId: string
}) {
  const rows = useAtomValue(replicaAtoms.bookmarks.rows(account))
  const [setResult, set] = useAtom(replicaAtoms.bookmarks.set(account))
  const [removeResult, remove] = useAtom(replicaAtoms.bookmarks.remove(account))
  if (AsyncResult.isFailure(rows)) {
    return (
      <p role="alert">
        Could not open bookmarks: {describeWriteFailure(rows.cause)}
      </p>
    )
  }
  if (!AsyncResult.isSuccess(rows)) {
    return <p role="status">Loading bookmarks…</p>
  }
  return (
    <LoadedBookmarkToggle
      characterId={characterId}
      saved={rows.value.has(characterId)}
      set={set}
      remove={remove}
      setResult={setResult}
      removeResult={removeResult}
    />
  )
}

function LoadedBookmarkToggle({
  characterId,
  saved,
  set,
  remove,
  setResult,
  removeResult,
}: {
  characterId: string
  saved: boolean
  set: (bookmark: import("../bookmarks/Bookmarks.ts").Bookmark) => void
  remove: (characterId: string) => void
  setResult: import("effect/reactivity/AsyncResult").AsyncResult<void, unknown>
  removeResult: import("effect/reactivity/AsyncResult").AsyncResult<
    void,
    unknown
  >
}) {
  return (
    <>
      {AsyncResult.isFailure(setResult) && (
        <p role="alert">
          Could not save bookmark: {describeWriteFailure(setResult.cause)}
        </p>
      )}
      {AsyncResult.isFailure(removeResult) && (
        <p role="alert">
          Could not remove bookmark: {describeWriteFailure(removeResult.cause)}
        </p>
      )}
      <button
        type="button"
        aria-pressed={saved}
        aria-label={saved ? "Remove bookmark" : "Bookmark character"}
        onClick={() =>
          saved
            ? remove(characterId)
            : set({ characterId, createdAt: new Date() })
        }
      >
        {saved ? "Remove bookmark" : "Bookmark"}
      </button>
    </>
  )
}

function OutfitPanel({
  replica,
  readOnly,
}: {
  replica: CharacterRuntime
  readOnly: boolean
}) {
  const outfitResult = useAtomValue(replica.outfits)
  const [writeError, setWriteError] = useState<string>()
  const write = (effect: Effect.Effect<unknown, unknown>) => {
    setWriteError(undefined)
    void Effect.runPromise(effect).catch((cause) =>
      setWriteError(`Could not save outfit: ${describeWriteFailure(cause)}`),
    )
  }
  const characterId = replica.config.characterId
  if (!AsyncResult.isSuccess(outfitResult)) {
    return AsyncResult.isFailure(outfitResult) ? (
      <section role="alert">
        Could not read outfits: {describeWriteFailure(outfitResult.cause)}
      </section>
    ) : (
      <p role="status">Loading outfits…</p>
    )
  }
  const characterOutfits = Array.from(outfitResult.value.values())
    .filter((outfit) => outfit.characterId === characterId)
    .sort((a, b) => a.name.localeCompare(b.name))

  return (
    <section aria-labelledby="outfits-heading">
      <h2 id="outfits-heading">Outfits</h2>
      {writeError && <p role="alert">{writeError}</p>}
      {characterOutfits.length === 0 ? (
        <p>No outfits yet.</p>
      ) : (
        <ul>
          {characterOutfits.map((outfit) => (
            <li key={outfit.id}>
              <label>
                Outfit name
                <LwwInput
                  testId={`outfit-${outfit.id}`}
                  value={outfit.name}
                  disabled={readOnly}
                  onChange={(name) =>
                    !readOnly && write(replica.patchOutfit(outfit.id, { name }))
                  }
                />
              </label>
              <button
                type="button"
                aria-label={`Remove outfit ${outfit.name}`}
                disabled={readOnly}
                onClick={() =>
                  !readOnly && write(replica.removeOutfit(outfit.id))
                }
              >
                Remove
              </button>
            </li>
          ))}
        </ul>
      )}
      <button
        type="button"
        disabled={readOnly}
        onClick={() =>
          !readOnly &&
          write(
            replica.setOutfit({
              characterId,
              id: Schema.decodeSync(OutfitId)(crypto.randomUUID()),
              name: "",
            }),
          )
        }
      >
        Add outfit
      </button>
    </section>
  )
}

const describeWriteFailure = (cause: unknown) => {
  const error = Cause.isCause(cause) ? Cause.squash(cause) : cause
  return error instanceof Error ? error.message : String(error)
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
  replica: CharacterRuntime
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
