import { useAtom, useAtomValue } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schema from "effect/Schema"
import { useEffect, useMemo, useRef, useState } from "react"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import {
  bookmarkStoreIdFor,
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
} from "../bookmarks/Bookmarks.ts"
import {
  type Character,
  CharacterRow,
  CharacterStatus,
  type DocumentField,
  OutfitRow,
} from "../character/Character.ts"
import { OutfitId } from "../character/Outfit.ts"
import type { CharacterRuntime } from "../sync/CharacterRuntime.ts"
import { replicaAtoms, type AccountKey } from "../sync/ReplicaRuntime.ts"
import { bindTextarea } from "../sync/textareaBinding.ts"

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
  const [writeResult, write] = useAtom(replica.writeCharacter)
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
    !readOnly &&
    write(CharacterRow.patch(replica.config.characterId, fields).payload)
  return (
    <form className="editor" onSubmit={(e) => e.preventDefault()}>
      {AsyncResult.isFailure(writeResult) && (
        <p role="alert">
          Could not save character: {describeWriteFailure(writeResult.cause)}
        </p>
      )}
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
  const bookmarks = replicaAtoms.bookmarks(account)
  const spaceId = bookmarkStoreIdFor(account.userId)
  const rows = useAtomValue(bookmarks.query(spaceId, ReadBookmarks)(undefined))
  const mutation = useMemo(
    () => bookmarks.mutation(spaceId, WriteBookmark),
    [bookmarks, spaceId],
  )
  const [writeResult, write] = useAtom(mutation)
  const lastAction = useRef<"save" | "remove">("save")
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
      set={(bookmark) => {
        lastAction.current = "save"
        write(BookmarkRow.set(bookmark).payload)
      }}
      remove={(id) => {
        lastAction.current = "remove"
        write(BookmarkRow.remove(id).payload)
      }}
      failureAction={lastAction.current}
      writeResult={writeResult}
    />
  )
}

function LoadedBookmarkToggle({
  characterId,
  saved,
  set,
  remove,
  failureAction,
  writeResult,
}: {
  characterId: string
  saved: boolean
  set: (bookmark: import("../bookmarks/Bookmarks.ts").Bookmark) => void
  remove: (characterId: string) => void
  failureAction: "save" | "remove"
  writeResult: import("effect/reactivity/AsyncResult").AsyncResult<
    void,
    unknown
  >
}) {
  return (
    <>
      {AsyncResult.isFailure(writeResult) && (
        <p role="alert">
          Could not {failureAction} bookmark:{" "}
          {describeWriteFailure(writeResult.cause)}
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
  const [writeResult, write] = useAtom(replica.writeOutfit)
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
      {AsyncResult.isFailure(writeResult) && (
        <p role="alert">
          Could not save outfit: {describeWriteFailure(writeResult.cause)}
        </p>
      )}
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
                    !readOnly &&
                    write(
                      OutfitRow.patch({ characterId, id: outfit.id }, { name })
                        .payload,
                    )
                  }
                />
              </label>
              <button
                type="button"
                aria-label={`Remove outfit ${outfit.name}`}
                disabled={readOnly}
                onClick={() =>
                  !readOnly &&
                  write(
                    OutfitRow.remove({ characterId, id: outfit.id }).payload,
                  )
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
            OutfitRow.set({
              characterId,
              id: Schema.decodeSync(OutfitId)(crypto.randomUUID()),
              name: "",
            }).payload,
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
