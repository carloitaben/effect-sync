import type { useAtom } from "@effect/atom-react"
import type * as Cause from "effect/Cause"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { useMemo } from "react"
import { BookmarkRow, type Bookmark } from "../../bookmarks/Bookmarks.ts"
import type { DirectoryRow } from "../../directory/Directory.ts"
import { describeCause, type AccountKey } from "../AppRuntime.ts"
import {
  classifyProjectionRecovery,
  type ProjectionRecovery,
} from "../ProjectionRecovery.ts"
import { useBookmarks } from "./useBookmarks.ts"

export function BookmarksPanel(props: {
  account: AccountKey
  rows: ReadonlyArray<DirectoryRow>
  onSelect: (id: string) => void
}) {
  const {
    rows,
    writeResult: removeResult,
    write: remove,
    rebuildResult,
    rebuild,
  } = useBookmarks(props.account)
  if (AsyncResult.isFailure(rows)) {
    return (
      <BookmarkRecovery
        cause={rows.cause}
        rebuildResult={rebuildResult}
        rebuild={rebuild}
      />
    )
  }
  if (!AsyncResult.isSuccess(rows)) {
    return <p role="status">Loading saved references…</p>
  }
  return (
    <LoadedBookmarks
      {...props}
      bookmarks={rows.value}
      remove={(characterId) => remove(BookmarkRow.remove(characterId).payload)}
      removeResult={removeResult}
    />
  )
}

const guidanceOf = (recovery: ProjectionRecovery): string => {
  if (recovery._tag === "Reload") {
    switch (recovery.reason) {
      case "blocked":
        return "Another tab is blocking saved references. Close the other tabs and reload the page."
      case "newer":
        return "Saved references were created by a newer version of this app. Reload after updating the app."
      case "released":
        return "Saved references were closed. Reload the page to continue."
      case "failed":
        return "Saved references could not be opened in this tab. Reload the page to continue."
      case "session":
        return "Reload the page to reopen saved references."
    }
  }
  if (recovery._tag === "Rebuild")
    return "Saved references are out of date with the local journal. Rebuilding only the saved-reference rows from the durable journal is safe offline; history and pending uploads are kept."
  if (recovery._tag === "Storage")
    return "Saved references could not be read from local storage. Reload the page to retry, or rebuild only the saved-reference rows from the durable journal (the journal is left untouched; rebuild needs the journal to be readable)."
  return "Saved references could not be read because of an unexpected error. Reload the page to try again."
}

function BookmarkRecovery(props: {
  cause: Cause.Cause<unknown>
  rebuildResult: AsyncResult.AsyncResult<void, unknown>
  rebuild: () => void
}) {
  const recovery = useMemo(
    () =>
      classifyProjectionRecovery(
        props.cause,
        AsyncResult.isFailure(props.rebuildResult)
          ? props.rebuildResult.cause
          : undefined,
      ),
    [props.cause, props.rebuildResult],
  )
  const rebuilding = AsyncResult.isWaiting(props.rebuildResult)
  const reloadButton = (
    <button type="button" onClick={() => window.location.reload()}>
      Reload page
    </button>
  )
  const rebuildButton = (
    <button type="button" disabled={rebuilding} onClick={() => props.rebuild()}>
      {rebuilding ? "Rebuilding saved references…" : "Rebuild saved references"}
    </button>
  )
  return (
    <section aria-labelledby="bookmarks-heading">
      <h2 id="bookmarks-heading">Saved references</h2>
      <p role="alert">
        Could not open saved references: {describeCause(props.cause)}
      </p>
      <p>{guidanceOf(recovery)}</p>
      {recovery._tag === "Reload" || recovery._tag === "Unexpected" ? (
        reloadButton
      ) : recovery._tag === "Rebuild" ? (
        rebuildButton
      ) : (
        <>
          {reloadButton} {rebuildButton}
        </>
      )}
      {AsyncResult.isFailure(props.rebuildResult) && (
        <p role="alert">
          Could not rebuild saved references:{" "}
          {describeCause(props.rebuildResult.cause)}
        </p>
      )}
    </section>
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
  const names = useMemo(
    () => new Map(props.rows.map((row) => [row.id, row.name])),
    [props.rows],
  )
  const entries = useMemo(
    () =>
      Array.from(props.bookmarks.values()).sort(
        (a, b) => a.createdAt.getTime() - b.createdAt.getTime(),
      ),
    [props.bookmarks],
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
