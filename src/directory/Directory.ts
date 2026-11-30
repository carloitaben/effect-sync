import * as Effect from "effect/Effect"
import * as Order from "effect/Order"
import * as Schema from "effect/Schema"
import { AccessRole } from "../auth/AccessRole.ts"
import { Character } from "../character/Character.ts"

export const DirectoryRow = Schema.Struct({
  ...Character.fields,
  role: AccessRole,
})
export type DirectoryRow = typeof DirectoryRow.Type

export const DirectorySnapshot = Schema.Struct({
  _tag: Schema.Literal("Snapshot"),
  userId: Schema.String,
  rows: Schema.Array(DirectoryRow),
})
export type DirectorySnapshot = typeof DirectorySnapshot.Type

export const DirectoryQueryResult = Schema.Struct({
  _tag: Schema.Literal("Query"),
  userId: Schema.String,
  rows: Schema.Array(DirectoryRow),
})
export type DirectoryQueryResult = typeof DirectoryQueryResult.Type

export const DirectoryResponse = Schema.Union([
  DirectorySnapshot,
  DirectoryQueryResult,
])
export type DirectoryResponse = typeof DirectoryResponse.Type

/**
 * Search and sort use SQLite's ASCII-only case fold. Sort order is Unicode
 * code-point order, with id as a stable tie-breaker.
 */
export const DirectoryQuery = Schema.Struct({
  search: Schema.String.pipe(Schema.withDecodingDefault(Effect.succeed(""))),
  status: Schema.optional(Character.fields.status),
  isArchived: Schema.optional(Schema.Boolean),
  sort: Schema.Literals(["name", "species", "status"]).pipe(
    Schema.withDecodingDefault(Effect.succeed("name")),
  ),
  direction: Schema.Literals(["asc", "desc"]).pipe(
    Schema.withDecodingDefault(Effect.succeed("asc")),
  ),
})
export type DirectoryQuery = typeof DirectoryQuery.Type
export type DirectoryQueryInput = typeof DirectoryQuery.Encoded

export const normalizeDirectoryQuery = (query: unknown): DirectoryQuery =>
  Schema.decodeUnknownSync(DirectoryQuery)(query)

const encodedCodePointOrder = Order.mapInput(Order.String, (value: string) =>
  Array.from(value, (char) =>
    (char.codePointAt(0) ?? 0).toString(16).padStart(6, "0"),
  ).join(""),
)
const codePointOrder = (left: string, right: string) =>
  left === right ? 0 : encodedCodePointOrder(left, right)

export const matchesDirectoryQuery = (
  row: DirectoryRow,
  query: DirectoryQueryInput,
) => matchesNormalizedDirectoryQuery(row, normalizeDirectoryQuery(query))

const matchesNormalizedDirectoryQuery = (
  row: DirectoryRow,
  normalized: DirectoryQuery,
) => {
  const needle = asciiLower(normalized.search)
  return (
    (normalized.status === undefined || row.status === normalized.status) &&
    (normalized.isArchived === undefined ||
      row.isArchived === normalized.isArchived) &&
    (needle === "" ||
      asciiLower(row.name).includes(needle) ||
      asciiLower(row.species).includes(needle))
  )
}

export const compareDirectoryRows = (
  left: DirectoryRow,
  right: DirectoryRow,
  query: DirectoryQueryInput,
) => compareNormalizedDirectoryRows(left, right, normalizeDirectoryQuery(query))

const compareNormalizedDirectoryRows = (
  left: DirectoryRow,
  right: DirectoryRow,
  normalized: DirectoryQuery,
) => {
  const primary = codePointOrder(
    asciiLower(left[normalized.sort]),
    asciiLower(right[normalized.sort]),
  )
  const stable = primary === 0 ? codePointOrder(left.id, right.id) : primary
  return normalized.direction === "desc" ? -stable : stable
}

export const filterAndSortDirectory = (
  rows: ReadonlyArray<DirectoryRow>,
  query: DirectoryQueryInput,
) => {
  const normalized = normalizeDirectoryQuery(query)
  return rows
    .filter((row) => matchesNormalizedDirectoryQuery(row, normalized))
    .slice()
    .sort((left, right) =>
      compareNormalizedDirectoryRows(left, right, normalized),
    )
}

/** SQLite lower() and NOCASE fold ASCII only; match that behavior on clients. */
const asciiLower = (value: string) =>
  value.replace(/[A-Z]/g, (char) => char.toLowerCase())
