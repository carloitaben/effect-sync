import "./DirectoryPanel.css"
import { useMemo, type ChangeEvent } from "react"
import {
  filterAndSortDirectory,
  normalizeDirectoryQuery,
  type DirectoryQueryInput,
  type DirectoryRow,
} from "./Directory.ts"

export type DirectoryViewStatus =
  | { _tag: "Online" }
  | { _tag: "Refreshing" }
  | { _tag: "Offline" }
  | { _tag: "Blocked" }
  | { _tag: "Error"; message: string }

export type DirectoryPanelProps = {
  rows: ReadonlyArray<DirectoryRow>
  query: DirectoryQueryInput
  onQueryChange: (query: DirectoryQueryInput) => void
  onSelect: (characterId: string) => void
  onRefresh: () => void
  selectedCharacterId: string | null
  pendingIDs: ReadonlySet<string>
  viewStatus: DirectoryViewStatus
  bookmarkedIDs?: ReadonlySet<string>
  onBookmark?: (characterId: string) => void
}

export function DirectoryPanel({
  rows,
  query,
  onQueryChange,
  onSelect,
  onRefresh,
  selectedCharacterId,
  pendingIDs,
  viewStatus,
  bookmarkedIDs = new Set(),
  onBookmark,
}: DirectoryPanelProps) {
  const normalized = normalizeDirectoryQuery(query)
  const visibleRows = useMemo(
    () => filterAndSortDirectory(rows, query),
    [rows, query],
  )
  const update = (change: Partial<DirectoryQueryInput>) =>
    onQueryChange({ ...query, ...change })
  const setSearch = (event: ChangeEvent<HTMLInputElement>) =>
    update({ search: event.currentTarget.value || undefined })

  return (
    <section className="directory-panel" aria-label="Character directory">
      <header className="directory-panel__header">
        <h2>Characters</h2>
        <button
          type="button"
          onClick={onRefresh}
          disabled={
            viewStatus._tag === "Offline" ||
            viewStatus._tag === "Refreshing" ||
            viewStatus._tag === "Blocked"
          }
        >
          {viewStatus._tag === "Refreshing" ? "Refreshing…" : "Refresh"}
        </button>
      </header>

      {viewStatus._tag === "Offline" && (
        <p className="directory-panel__notice" role="status">
          Offline. Showing available characters; changes may not be current.
        </p>
      )}
      {viewStatus._tag === "Refreshing" && (
        <p className="directory-panel__notice" role="status">
          Refreshing character directory…
        </p>
      )}
      {viewStatus._tag === "Error" && (
        <p className="directory-panel__notice" role="status">
          Could not refresh the directory: {viewStatus.message}
        </p>
      )}
      {viewStatus._tag === "Blocked" && (
        <p className="directory-panel__notice" role="alert">
          The local directory cache could not be read. In this local demo, reset
          only the derived <code>account-projection</code> database in your
          browser developer tools, then reload. Never delete character journals
          or pending uploads.
        </p>
      )}

      <div className="directory-panel__filters">
        <label>
          Search name or species
          <input type="search" value={normalized.search} onChange={setSearch} />
        </label>
        <label>
          Status
          <select
            value={normalized.status ?? ""}
            onChange={(event) =>
              update({
                status:
                  (event.currentTarget
                    .value as DirectoryQueryInput["status"]) || undefined,
              })
            }
          >
            <option value="">All statuses</option>
            <option value="draft">Draft</option>
            <option value="active">Active</option>
            <option value="retired">Retired</option>
          </select>
        </label>
        <label>
          Archive
          <select
            value={
              normalized.isArchived === undefined
                ? ""
                : String(normalized.isArchived)
            }
            onChange={(event) =>
              update({
                isArchived:
                  event.currentTarget.value === ""
                    ? undefined
                    : event.currentTarget.value === "true",
              })
            }
          >
            <option value="">All characters</option>
            <option value="false">Not archived</option>
            <option value="true">Archived</option>
          </select>
        </label>
        <label>
          Sort by
          <select
            value={normalized.sort}
            onChange={(event) =>
              update({
                sort: event.currentTarget.value as NonNullable<
                  DirectoryQueryInput["sort"]
                >,
              })
            }
          >
            <option value="name">Name</option>
            <option value="species">Species</option>
            <option value="status">Status</option>
          </select>
        </label>
        <label>
          Order
          <select
            value={normalized.direction}
            onChange={(event) =>
              update({
                direction: event.currentTarget.value as NonNullable<
                  DirectoryQueryInput["direction"]
                >,
              })
            }
          >
            <option value="asc">Ascending</option>
            <option value="desc">Descending</option>
          </select>
        </label>
      </div>

      <p className="directory-panel__count" aria-live="polite">
        {visibleRows.length} of {rows.length} characters
      </p>
      <div className="directory-panel__table-wrap">
        <table>
          <thead>
            <tr>
              <th scope="col">Name</th>
              <th scope="col">Saved</th>
              <th scope="col">Species</th>
              <th scope="col">Status</th>
              <th scope="col">Access</th>
              <th scope="col">Sync</th>
            </tr>
          </thead>
          <tbody>
            {visibleRows.map((row) => (
              <tr
                key={row.id}
                className={
                  row.id === selectedCharacterId
                    ? "directory-panel__row directory-panel__row--selected"
                    : "directory-panel__row"
                }
                aria-current={
                  row.id === selectedCharacterId ? "true" : undefined
                }
              >
                <th scope="row">
                  <button
                    type="button"
                    className="directory-panel__character"
                    onClick={() => onSelect(row.id)}
                  >
                    {row.name}
                  </button>
                  {row.isArchived && (
                    <span className="directory-panel__archived">Archived</span>
                  )}
                </th>
                <td>
                  {onBookmark && (
                    <button
                      type="button"
                      aria-label={
                        bookmarkedIDs.has(row.id)
                          ? `Remove bookmark for ${row.name}`
                          : `Bookmark ${row.name}`
                      }
                      aria-pressed={bookmarkedIDs.has(row.id)}
                      onClick={() => onBookmark(row.id)}
                    >
                      {bookmarkedIDs.has(row.id) ? "★" : "☆"}
                    </button>
                  )}
                </td>
                <td>{row.species}</td>
                <td>{row.status}</td>
                <td>{row.role}</td>
                <td>
                  {pendingIDs.has(row.id) ? (
                    <span>Local changes pending</span>
                  ) : (
                    <span aria-label="No pending local changes">—</span>
                  )}
                </td>
              </tr>
            ))}
            {visibleRows.length === 0 && (
              <tr>
                <td colSpan={6}>No characters match these filters.</td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </section>
  )
}
