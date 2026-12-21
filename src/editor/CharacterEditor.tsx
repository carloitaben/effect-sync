import { useAtom, useAtomValue } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as Option from "effect/Option"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schema from "effect/Schema"
import { useEffect, useRef, useState } from "react"
import {
  describeCause as describeWriteFailure,
  type AccountKey,
} from "../app/AppRuntime.ts"
import { useBookmarks } from "../app/bookmarks/useBookmarks.ts"
import type { PermissionStatus } from "../auth/PermissionStatus.ts"
import { BookmarkRow } from "../bookmarks/Bookmarks.ts"
import {
  type Character,
  CharacterRow,
  CharacterStatus,
  type DocumentField,
  OutfitRow,
} from "../character/Character.ts"
import type { CharacterRuntime } from "../character/CharacterRuntime.ts"
import { OutfitId } from "../character/Outfit.ts"
import { bindTextarea } from "../character/textareaBinding.ts"
import { SessionError } from "../replication/projection/ProjectionReadError.ts"
import { ProjectionRepairRequired } from "../replication/projection/ProjectionMaterializer.ts"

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
      return <CharacterRecovery replica={replica} cause={character.cause} />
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

type CharacterRecoveryKind = "reload" | "rebuild" | "both"

const recoveryKind = (cause: Cause.Cause<unknown>): CharacterRecoveryKind => {
  const error = Cause.squash(cause)
  if (error instanceof SessionError) return "reload"
  if (
    error instanceof ProjectionRepairRequired &&
    error.reason === "schema-newer"
  )
    return "reload"
  if (error instanceof ProjectionRepairRequired) return "rebuild"
  // A plain storage fault is not proof that the derived rows are stale.
  return "both"
}

/**
 * Reachable whenever the character read fails, not only after a loaded editor:
 * reload is always safe, and rebuilding only the derived character rows never
 * deletes journal history, pending uploads, or the in-memory Yjs document.
 */
function CharacterRecovery({
  replica,
  cause,
}: {
  replica: CharacterRuntime
  cause: Cause.Cause<unknown>
}) {
  const [rebuildResult, rebuild] = useAtom(replica.rebuildProjection)
  const kind =
    AsyncResult.isFailure(rebuildResult) &&
    recoveryKind(rebuildResult.cause) === "reload"
      ? "reload"
      : recoveryKind(cause)
  const rebuilding = AsyncResult.isWaiting(rebuildResult)
  const reload = (
    <button type="button" onClick={() => window.location.reload()}>
      Reload page
    </button>
  )
  const rebuildButton = (
    <button type="button" disabled={rebuilding} onClick={() => rebuild()}>
      {rebuilding ? "Rebuilding character…" : "Rebuild character projection"}
    </button>
  )
  return (
    <section
      data-testid="character-recovery"
      aria-labelledby="character-recovery-heading"
    >
      <h2 id="character-recovery-heading">Character</h2>
      <p role="alert">
        Could not read character: {describeWriteFailure(cause)}
      </p>
      <p>
        {kind === "reload"
          ? "Character data could not be opened in this tab. If it was created by a newer version of this app, update the app before reloading."
          : kind === "rebuild"
            ? "The derived character rows are out of date with the local journal. Rebuilding only the character projection from the durable journal is safe offline; history, pending uploads, and the Yjs document are kept."
            : "Character data could not be read from local storage. Reload the page to retry, or rebuild only the derived character rows from the durable journal (the journal is left untouched)."}
      </p>
      {kind === "reload" ? (
        reload
      ) : kind === "rebuild" ? (
        rebuildButton
      ) : (
        <>
          {reload} {rebuildButton}
        </>
      )}
      {AsyncResult.isFailure(rebuildResult) && (
        <p role="alert">
          Could not rebuild character projection:{" "}
          {describeWriteFailure(rebuildResult.cause)}
        </p>
      )}
    </section>
  )
}

function BookmarkToggle({
  account,
  characterId,
}: {
  account: AccountKey
  characterId: string
}) {
  const { rows, writeResult, write } = useBookmarks(account)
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
