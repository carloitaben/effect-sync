import type { useAtom } from "@effect/atom-react"
import * as Cause from "effect/Cause"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { useMemo } from "react"
import type { DirectoryRow } from "../directory/Directory.ts"
import { SessionError } from "../replication/AccountProjection.ts"
import {
  ProjectionRepairRequired,
  ProjectionResetPending,
} from "../replication/ProjectionMaterializer.ts"
import { describeCause, type AccountKey } from "../sync/ReplicaRuntime.ts"
import { BookmarkRow, type Bookmark } from "./Bookmarks.ts"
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

type Recovery =
  | { readonly _tag: "Reload"; readonly guidance: string }
  /** Known out-of-date derived rows; rebuild is the specific repair. */
  | { readonly _tag: "Rebuild"; readonly guidance: string }
  /** A read/storage fault; the rows may be damaged but are not known stale. */
  | { readonly _tag: "Storage"; readonly guidance: string }
  | { readonly _tag: "Blocked"; readonly guidance: string }

const reload = (guidance: string): Recovery => ({ _tag: "Reload", guidance })

/**
 * Terminal owner states need a reload, not a rebuild: the local derived rows
 * cannot be repaired while the account projection database is newer than this
 * tab or another connection blocks it.
 */
const classify = (cause: Cause.Cause<unknown>): Recovery => {
  const error = Cause.squash(cause)
  if (error instanceof SessionError) {
    switch (error.session._tag) {
      case "ReloadRequired":
        return error.session.reason._tag === "Blocked"
          ? reload(
              "Another tab is blocking saved references. Close the other tabs and reload the page.",
            )
          : reload(
              "Saved references were created by a newer version of this app. Reload after updating the app.",
            )
      case "Released":
        return reload(
          "Saved references were closed. Reload the page to continue.",
        )
      case "Failed":
        return reload(
          "Saved references could not be opened in this tab. Reload the page to continue.",
        )
      default:
        return reload("Reload the page to reopen saved references.")
    }
  }
  if (error instanceof ProjectionResetPending)
    return {
      _tag: "Blocked",
      guidance:
        "Saved references are waiting for a reset to finish. Reload the page to continue.",
    }
  if (error instanceof ProjectionRepairRequired)
    return {
      _tag: "Rebuild",
      guidance:
        "Saved references are out of date with the local journal. Rebuilding only the saved-reference rows from the durable journal is safe offline; history and pending uploads are kept.",
    }
  // A plain ProjectionError (or an unexpected failure) is a read/storage
  // fault, not proof that the rows are stale. Do not claim they are out of
  // date; offer a reload and the local derived rebuild as an explicit option.
  return {
    _tag: "Storage",
    guidance:
      "Saved references could not be read from local storage. Reload the page to retry, or rebuild only the saved-reference rows from the durable journal (the journal is left untouched; rebuild needs the journal to be readable).",
  }
}

function BookmarkRecovery(props: {
  cause: Cause.Cause<unknown>
  rebuildResult: AsyncResult.AsyncResult<void, unknown>
  rebuild: () => void
}) {
  const recovery = useMemo(() => classify(props.cause), [props.cause])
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
      <p>{recovery.guidance}</p>
      {recovery._tag === "Reload" ? (
        reloadButton
      ) : recovery._tag === "Rebuild" ? (
        rebuildButton
      ) : recovery._tag === "Storage" ? (
        <>
          {reloadButton} {rebuildButton}
        </>
      ) : null}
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
