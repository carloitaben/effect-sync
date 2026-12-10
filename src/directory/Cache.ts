import { IndexedDbQueryBuilder, IndexedDbTable } from "@effect/platform-browser"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import type { AccessRole } from "../auth/AccessRole.ts"
import {
  Character,
  type Character as CharacterRow,
} from "../character/Character.ts"
import {
  CharacterPresence,
  resolveCharacter,
} from "../character/CharacterProjection.ts"
import type {
  Handle,
  ProjectionDatabaseService,
} from "../replication/browser/AccountProjection.ts"
import { projectionVersion } from "../replication/projection/ProjectionSchema.ts"
import { DirectoryRow, type DirectorySnapshot } from "./Directory.ts"

/** The account database is already server/user partitioned, so one fixed key. */
export const DirectoryCacheKey = "directory"

/**
 * Browser-local character projection for one member of the account directory.
 * The tagged union replaces the illegal pending/awaiting boolean combinations:
 *
 * - `pending`: a local scalar write is not acknowledged yet.
 * - `awaitingCanonical`: the write was acknowledged and the row stays local
 *   until a snapshot captures this token and returns the canonical row.
 * - `settled`: a local projection that is no longer displayed.
 *
 * A `null` row is a removal tombstone. The row never carries a role; the
 * snapshot owns canonical roles and membership.
 */
export const CacheOverlay = Schema.Union([
  Schema.TaggedStruct("pending", {
    id: Schema.String,
    row: Schema.NullOr(Character),
  }),
  Schema.TaggedStruct("awaitingCanonical", {
    id: Schema.String,
    row: Schema.NullOr(Character),
    token: Schema.Int,
  }),
  Schema.TaggedStruct("settled", {
    id: Schema.String,
    row: Schema.NullOr(Character),
  }),
])

export type CacheOverlay = typeof CacheOverlay.Type

/**
 * The whole directory cache is one typed row: the last accepted server
 * snapshot, its local overlays, and the small control counters. `counter` is
 * the single durable monotonic source for snapshot order tickets and
 * awaiting-canonical tokens; `lastAppliedSnapshotTicket` rejects a response
 * that was issued before the snapshot already applied.
 */
export const DirectoryCacheTable = IndexedDbTable.make({
  name: "directory-cache",
  schema: Schema.Struct({
    key: Schema.Literal(DirectoryCacheKey),
    snapshot: Schema.Array(DirectoryRow),
    snapshotKnown: Schema.Boolean,
    overlays: Schema.Array(CacheOverlay),
    counter: Schema.Int,
    lastAppliedSnapshotTicket: Schema.Int,
  }),
  keyPath: "key",
})

export type DirectoryCacheModel = typeof DirectoryCacheTable.tableSchema.Type

/**
 * The native version the directory cache writes into: its own table plus the
 * shared projection control tables. The application composes the physical
 * database from these tables; the domain never imports that composition.
 */
export const DirectoryCacheVersion = projectionVersion(DirectoryCacheTable)

/** A fresh database is an empty, never-loaded directory, not a fallback. */
export const emptyDirectoryCache: DirectoryCacheModel = {
  key: DirectoryCacheKey,
  snapshot: [],
  snapshotKnown: false,
  overlays: [],
  counter: 0,
  lastAppliedSnapshotTicket: 0,
}

/**
 * A durable cache failure is visible: decoding and storage errors never turn
 * into an empty cache, an automatic delete, or a network read.
 */
export type DirectoryCacheError =
  | { readonly _tag: "CacheInvalid"; readonly cause: unknown }
  | { readonly _tag: "CacheUnavailable"; readonly cause: unknown }
  | { readonly _tag: "UnknownCharacter"; readonly characterId: string }
  | { readonly _tag: "AccountMismatch" }

/** The account directory authority, derived only from an accepted snapshot. */
export type DirectoryMembership =
  | { readonly _tag: "Unknown" }
  | { readonly _tag: "Member"; readonly role: AccessRole }
  | { readonly _tag: "Revoked" }

/** The display rows derived from a cache model; local rows never add members. */
export type DirectoryCacheView = {
  readonly snapshotRows: ReadonlyArray<DirectoryRow>
  readonly rows: ReadonlyArray<DirectoryRow>
  readonly pendingIds: ReadonlyArray<string>
  readonly snapshotKnown: boolean
}

/** Snapshot request scope captured before the network read. */
export type SnapshotRequest = {
  readonly ticket: number
  readonly awaiting: ReadonlyMap<string, number>
}

export interface DirectoryCache {
  /** Read the durable model, or the empty unknown directory when absent. */
  readonly load: Effect.Effect<DirectoryCacheModel, DirectoryCacheError>
  /** Order ticket plus awaiting tokens captured before the network read. */
  readonly beginSnapshot: Effect.Effect<SnapshotRequest, DirectoryCacheError>
  /** Apply a full snapshot if it is not older than one already applied. */
  readonly commitSnapshot: (
    request: SnapshotRequest,
    snapshot: DirectorySnapshot,
  ) => Effect.Effect<DirectoryCacheModel, DirectoryCacheError>
  /** Record one journal-derived local character projection for a member. */
  readonly recordLocalProjection: (
    characterId: string,
    presence: CharacterPresence | undefined,
    pendingScalar: boolean,
  ) => Effect.Effect<DirectoryCacheModel, DirectoryCacheError>
}

const cacheErrorTags = new Set([
  "CacheInvalid",
  "CacheUnavailable",
  "UnknownCharacter",
  "AccountMismatch",
])

const isCacheError = (error: unknown): error is DirectoryCacheError =>
  typeof error === "object" &&
  error !== null &&
  "_tag" in error &&
  typeof error._tag === "string" &&
  cacheErrorTags.has(error._tag)

/**
 * Map native query and session failures into the visible cache error union
 * while preserving the intentional domain failures raised inside a write.
 */
const toCacheError = (error: unknown): DirectoryCacheError => {
  if (isCacheError(error)) return error
  if (error instanceof IndexedDbQueryBuilder.IndexedDbQueryError)
    return error.reason === "DecodeError"
      ? { _tag: "CacheInvalid", cause: error }
      : { _tag: "CacheUnavailable", cause: error }
  return { _tag: "CacheUnavailable", cause: error }
}

type CacheVersion = typeof DirectoryCacheVersion
type CacheQueryBuilder =
  IndexedDbQueryBuilder.IndexedDbQueryBuilder<CacheVersion>

const cacheTables = [DirectoryCacheTable.tableName] as const

const readModel = (
  qb: CacheQueryBuilder,
): Effect.Effect<
  DirectoryCacheModel,
  IndexedDbQueryBuilder.IndexedDbQueryError
> =>
  qb
    .from(DirectoryCacheTable.tableName)
    .select()
    .equals(DirectoryCacheKey)
    .pipe(Effect.map((rows) => rows[0] ?? emptyDirectoryCache))

const writeModel = (
  qb: CacheQueryBuilder,
  model: DirectoryCacheModel,
): Effect.Effect<unknown, IndexedDbQueryBuilder.IndexedDbQueryError> =>
  qb.from(DirectoryCacheTable.tableName).upsert(model)

const writeTransaction = <A, E, R>(
  handle: Handle<CacheVersion>,
  effect: Effect.Effect<A, E, R>,
) =>
  handle.qb.withTransaction({ tables: cacheTables, mode: "readwrite" })(effect)

const usesLocalRow = (overlay: CacheOverlay) =>
  overlay._tag === "pending" || overlay._tag === "awaitingCanonical"

/** Character fields of a server row, without the canonical role. */
const seedOf = (row: DirectoryRow): CharacterRow => ({
  id: row.id,
  name: row.name,
  species: row.species,
  status: row.status,
  isArchived: row.isArchived,
})

const viewRows = (model: DirectoryCacheModel): ReadonlyArray<DirectoryRow> => {
  const overlays = new Map(
    model.overlays.filter(usesLocalRow).map((overlay) => [overlay.id, overlay]),
  )
  return model.snapshot.flatMap((serverRow) => {
    const overlay = overlays.get(serverRow.id)
    if (overlay === undefined) return [serverRow]
    if (overlay.row === null) return []
    return [{ ...overlay.row, role: serverRow.role }]
  })
}

/** Display rows, pending markers, and whether the snapshot is authoritative. */
export const directoryCacheView = (
  model: DirectoryCacheModel,
): DirectoryCacheView => ({
  snapshotRows: model.snapshot,
  rows: viewRows(model),
  pendingIds: model.overlays
    .filter((overlay) => overlay._tag === "pending")
    .map((overlay) => overlay.id),
  snapshotKnown: model.snapshotKnown,
})

/** Membership comes only from an accepted snapshot; overlays never grant it. */
export const directoryMembership = (
  view: Pick<DirectoryCacheView, "snapshotRows" | "snapshotKnown">,
  characterId: string,
): DirectoryMembership => {
  if (!view.snapshotKnown) return { _tag: "Unknown" }
  const row = view.snapshotRows.find(
    (candidate) => candidate.id === characterId,
  )
  return row === undefined
    ? { _tag: "Revoked" }
    : { _tag: "Member", role: row.role }
}

type OverlayTransition = {
  readonly overlay: CacheOverlay
  readonly counter: number
}

/**
 * The client's durable overlay rules: a pending write becomes awaiting on ack,
 * an already-awaiting overlay keeps its row and token, and anything else takes
 * the new journal-derived row. Tokens come from the shared durable counter.
 */
const transitionOverlay = (
  model: DirectoryCacheModel,
  previous: CacheOverlay | undefined,
  characterId: string,
  row: CharacterRow | null,
  pendingScalar: boolean,
): OverlayTransition => {
  if (pendingScalar)
    return {
      overlay: { _tag: "pending", id: characterId, row },
      counter: model.counter,
    }
  if (previous?._tag === "pending")
    return {
      overlay: {
        _tag: "awaitingCanonical",
        id: characterId,
        row: previous.row,
        token: model.counter + 1,
      },
      counter: model.counter + 1,
    }
  if (previous?._tag === "awaitingCanonical")
    return { overlay: previous, counter: model.counter }
  return {
    overlay: { _tag: "settled", id: characterId, row },
    counter: model.counter,
  }
}

/**
 * Durable directory cache over the checked account projection database.
 *
 * Every write runs in one native readwrite transaction that re-reads the
 * current durable model, applies the domain transition, and upserts the whole
 * singleton row. Two repositories, tabs, or a late snapshot response therefore
 * cannot overwrite a peer's pending row with a stale in-memory copy. No journal,
 * KV store, Yjs document, or network request is opened here.
 */
export const makeDirectoryCache = (
  database: ProjectionDatabaseService,
  options: { readonly userId: string },
): DirectoryCache => ({
  load: database
    .use(DirectoryCacheVersion)((handle) => readModel(handle.qb))
    .pipe(Effect.mapError(toCacheError)),

  beginSnapshot: database
    .use(DirectoryCacheVersion)((handle) =>
      writeTransaction(
        handle,
        Effect.gen(function* () {
          const current = yield* readModel(handle.qb)
          const ticket = current.counter + 1
          const awaiting = new Map<string, number>()
          for (const overlay of current.overlays) {
            if (overlay._tag === "awaitingCanonical")
              awaiting.set(overlay.id, overlay.token)
          }
          yield* writeModel(handle.qb, { ...current, counter: ticket })
          return { ticket, awaiting }
        }),
      ),
    )
    .pipe(Effect.mapError(toCacheError)),

  commitSnapshot: (request, snapshot) =>
    snapshot.userId === options.userId
      ? database
          .use(DirectoryCacheVersion)((handle) =>
            writeTransaction(
              handle,
              Effect.gen(function* () {
                const current = yield* readModel(handle.qb)
                if (request.ticket <= current.lastAppliedSnapshotTicket)
                  return current
                const authorized = new Set(snapshot.rows.map((row) => row.id))
                const overlays = current.overlays.filter(
                  (overlay) =>
                    authorized.has(overlay.id) &&
                    !(
                      overlay._tag === "awaitingCanonical" &&
                      request.awaiting.get(overlay.id) === overlay.token
                    ),
                )
                const next: DirectoryCacheModel = {
                  ...current,
                  snapshot: snapshot.rows,
                  snapshotKnown: true,
                  overlays,
                  lastAppliedSnapshotTicket: request.ticket,
                }
                yield* writeModel(handle.qb, next)
                return next
              }),
            ),
          )
          .pipe(Effect.mapError(toCacheError))
      : Effect.fail({ _tag: "AccountMismatch" } as const),

  recordLocalProjection: (characterId, presence, pendingScalar) =>
    database
      .use(DirectoryCacheVersion)((handle) =>
        writeTransaction(
          handle,
          Effect.gen(function* () {
            const current = yield* readModel(handle.qb)
            const serverRow = current.snapshot.find(
              (candidate) => candidate.id === characterId,
            )
            if (serverRow === undefined)
              return yield* Effect.fail({
                _tag: "UnknownCharacter",
                characterId,
              } as const)
            const resolved = resolveCharacter(presence, seedOf(serverRow))
            const transition = transitionOverlay(
              current,
              current.overlays.find((overlay) => overlay.id === characterId),
              characterId,
              resolved.character ?? null,
              pendingScalar,
            )
            const next: DirectoryCacheModel = {
              ...current,
              counter: transition.counter,
              overlays: [
                ...current.overlays.filter(
                  (overlay) => overlay.id !== characterId,
                ),
                transition.overlay,
              ],
            }
            yield* writeModel(handle.qb, next)
            return next
          }),
        ),
      )
      .pipe(Effect.mapError(toCacheError)),
})
