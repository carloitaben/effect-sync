import { useAtom, useAtomValue } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import type { DirectoryRow } from "../directory/Directory.ts"
import { replicaAtoms, type AccountKey } from "../sync/ReplicaRuntime.ts"
import type { Bookmark } from "./Bookmarks.ts"

export function BookmarksPanel(props: {
  account: AccountKey
  rows: ReadonlyArray<DirectoryRow>
  onSelect: (id: string) => void
}) {
  const rows = useAtomValue(replicaAtoms.bookmarks.rows(props.account))
  const [removeResult, remove] = useAtom(
    replicaAtoms.bookmarks.remove(props.account),
  )
  if (!AsyncResult.isSuccess(rows)) {
    return AsyncResult.isFailure(rows) ? (
      <p role="alert">
        Could not open saved references: {describeCause(rows.cause)}
      </p>
    ) : (
      <p role="status">Loading saved references…</p>
    )
  }
  return (
    <LoadedBookmarks
      {...props}
      bookmarks={rows.value}
      remove={remove}
      removeResult={removeResult}
    />
  )
}

function LoadedBookmarks(props: {
  account: AccountKey
  rows: ReadonlyArray<DirectoryRow>
  onSelect: (id: string) => void
  bookmarks: ReadonlyMap<string, Bookmark>
  remove: (characterId: string) => void
  removeResult: ReturnType<typeof useAtom>[0]
}) {
  const names = new Map(props.rows.map((row) => [row.id, row.name]))
  const entries = Array.from(props.bookmarks.values()).sort(
    (a, b) => a.createdAt.getTime() - b.createdAt.getTime(),
  )
  return (
    <section aria-labelledby="bookmarks-heading">
      <h2 id="bookmarks-heading">Saved references</h2>
      {AsyncResult.isFailure(props.removeResult) && (
        <p role="alert">
          Could not remove saved reference:{" "}
          {describeCause(props.removeResult.cause)}
        </p>
      )}
      {entries.length === 0 ? (
        <p>No saved references.</p>
      ) : (
        <ul>
          {entries.map((bookmark) => (
            <li key={bookmark.characterId}>
              {names.has(bookmark.characterId) ? (
                <button
                  type="button"
                  onClick={() => props.onSelect(bookmark.characterId)}
                >
                  {names.get(bookmark.characterId)}
                </button>
              ) : (
                <span>Unavailable reference</span>
              )}
              <button
                type="button"
                aria-label={`Remove saved reference ${names.get(bookmark.characterId) ?? "unavailable character"}`}
                onClick={() => props.remove(bookmark.characterId)}
              >
                Remove
              </button>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}

const describeCause = (cause: unknown) => {
  const error = Cause.isCause(cause) ? Cause.squash(cause) : cause
  return error instanceof Error ? error.message : String(error)
}
