import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import type { AccessRole } from "../auth/AccessRole.ts"
import { request } from "../auth/serverApi.ts"
import type { Character as CharacterType } from "../character/Character.ts"
import type { CharacterPresence } from "../character/CharacterProjection.ts"
import type { DirectoryCacheError, DirectoryCacheModel } from "./Cache.ts"
import {
  directoryCacheView,
  directoryMembership,
  emptyDirectoryCache,
} from "./Cache.ts"
import type { DirectoryCacheServiceShape } from "./CacheService.ts"
import {
  DirectoryResponse,
  filterAndSortDirectory,
  type DirectoryQueryInput,
  type DirectoryRow,
} from "./Directory.ts"

/**
 * The exposed client view of a durable overlay. The durable cache stores the
 * tagged `pending | awaitingCanonical | settled` state; this mapping keeps the
 * existing display/bootstrapping shape without a second persisted format.
 */
export type DirectoryOverlayState = {
  readonly id: string
  row: CharacterType | null
  pending: boolean
  awaitingCanonicalRevision: number | null
}

export type DirectoryClientError =
  | { readonly _tag: "AuthRequired" }
  | { readonly _tag: "AccountMismatch" }
  | { readonly _tag: "UnknownCharacter"; readonly characterId: string }
  | { readonly _tag: "CacheInvalid"; readonly cause: unknown }
  | { readonly _tag: "Unavailable"; readonly cause: unknown }

export type DirectoryClientState = {
  /** Server-authoritative rows, before any browser-local projection overlay. */
  readonly snapshotRows: ReadonlyArray<DirectoryRow>
  /** Persisted local projections with their upload/canonical provenance intact. */
  readonly overlays: ReadonlyArray<DirectoryOverlayState>
  readonly rows: ReadonlyArray<DirectoryRow>
  readonly pendingIds: ReadonlyArray<string>
  readonly error: DirectoryClientError | undefined
  readonly loading: boolean
  readonly snapshotKnown: boolean
}

export type Membership =
  | { readonly _tag: "Unknown" }
  | { readonly _tag: "Member"; readonly role: AccessRole }
  | { readonly _tag: "Revoked" }

export interface ClientDirectory {
  readonly state: SubscriptionRef.SubscriptionRef<DirectoryClientState>
  readonly membership: (characterId: string) => Effect.Effect<Membership>
  readonly query: (
    query: DirectoryQueryInput,
  ) => Effect.Effect<ReadonlyArray<DirectoryRow>>
  readonly refreshSnapshot: () => Effect.Effect<void, DirectoryClientError>
  /** Re-read the durable table only; used by peer hints and resume. */
  readonly reload: () => Effect.Effect<void, DirectoryClientError>
  readonly applyLocalProjection: (
    characterId: string,
    presence: CharacterPresence | undefined,
    pendingScalar: boolean,
  ) => Effect.Effect<void, DirectoryClientError>
}

const canonicalUrl = (serverUrl: string) =>
  `${serverUrl.replace(/\/+$/, "")}/directory`

const usesLocalRow = (overlay: DirectoryOverlayState) =>
  overlay.pending || overlay.awaitingCanonicalRevision !== null

export const characterForBootstrap = (
  state: DirectoryClientState,
  characterId: string,
): CharacterType | null | undefined => {
  const overlay = state.overlays.find((row) => row.id === characterId)
  if (overlay !== undefined && usesLocalRow(overlay)) return overlay.row
  return snapshotCharacter(state, characterId)
}

/** The server-authorized snapshot row for a character, never a local overlay. */
export const snapshotCharacter = (
  state: DirectoryClientState,
  characterId: string,
): CharacterType | undefined => {
  const row = state.snapshotRows.find(
    (candidate) => candidate.id === characterId,
  )
  if (row === undefined) return undefined
  return {
    id: row.id,
    name: row.name,
    species: row.species,
    status: row.status,
    isArchived: row.isArchived,
  }
}

/**
 * Trusted bootstrap candidates for a character: the current display row (local
 * overlay precedence, possibly `null`) and the server snapshot row. The
 * character runtime composes the journal presence over the selected seed; a
 * patch-only null overlay may fall back to the snapshot, while a journal
 * removal always wins in that composition.
 */
export const bootstrapCandidate = (
  state: DirectoryClientState,
  characterId: string,
): {
  readonly display: CharacterType | null | undefined
  readonly snapshot: CharacterType | undefined
} => ({
  display: characterForBootstrap(state, characterId),
  snapshot: snapshotCharacter(state, characterId),
})

const toClientError = (error: DirectoryCacheError): DirectoryClientError => {
  switch (error._tag) {
    case "CacheInvalid":
      return { _tag: "CacheInvalid", cause: error.cause }
    case "CacheUnavailable":
      return { _tag: "Unavailable", cause: error.cause }
    case "UnknownCharacter":
      return { _tag: "UnknownCharacter", characterId: error.characterId }
    case "AccountMismatch":
      return { _tag: "AccountMismatch" }
  }
}

const viewOf = (model: DirectoryCacheModel) => {
  const view = directoryCacheView(model)
  return {
    snapshotRows: view.snapshotRows,
    rows: view.rows,
    pendingIds: view.pendingIds,
    snapshotKnown: view.snapshotKnown,
    overlays: model.overlays.map((overlay): DirectoryOverlayState => ({
      id: overlay.id,
      row: overlay.row,
      pending: overlay._tag === "pending",
      awaitingCanonicalRevision:
        overlay._tag === "awaitingCanonical" ? overlay.token : null,
    })),
  }
}

const toState = (
  model: DirectoryCacheModel,
  loading: boolean,
  error: DirectoryClientError | undefined,
): DirectoryClientState => ({
  ...viewOf(model),
  loading,
  error,
})

/**
 * Directory client over the durable C1 cache. Ordinary reads, filters, sorts,
 * and resumes observe only the account cache table; the network is used only by
 * `refreshSnapshot`. The client owns loading/error presentation, while every
 * durable transition is performed by the repository inside one transaction.
 */
export const makeClientDirectory = (options: {
  readonly serverUrl: string
  readonly userId: string
  readonly cache: DirectoryCacheServiceShape
  readonly fetchSnapshot?: () => Effect.Effect<unknown, unknown>
}) =>
  Effect.gen(function* () {
    const loaded = yield* options.cache.load.pipe(
      Effect.match({
        onFailure: (error) => ({ ok: false as const, error }),
        onSuccess: (model) => ({ ok: true as const, model }),
      }),
    )
    const initialModel = loaded.ok ? loaded.model : emptyDirectoryCache
    const initialError: DirectoryClientError | undefined = loaded.ok
      ? undefined
      : toClientError(loaded.error)
    const state = yield* SubscriptionRef.make(
      toState(initialModel, false, initialError),
    )
    const setModel = (model: DirectoryCacheModel) =>
      SubscriptionRef.update(state, (current) => ({
        ...current,
        ...viewOf(model),
      }))
    const setFailure = (error: DirectoryCacheError) =>
      error._tag === "CacheInvalid" || error._tag === "CacheUnavailable"
        ? SubscriptionRef.update(state, (current) => ({
            ...current,
            error: toClientError(error),
          }))
        : Effect.void

    // A write through a shared cache instance refreshes the mounted view without
    // another journal read. Failures become visible, never an empty cache.
    yield* Effect.forkScoped(
      options.cache.changes.pipe(Stream.runForEach(setModel)),
    )
    yield* Effect.forkScoped(
      options.cache.failures.pipe(Stream.runForEach(setFailure)),
    )

    const refreshSnapshot = (): Effect.Effect<void, DirectoryClientError> =>
      Effect.gen(function* () {
        // A malformed durable row is a visible blocking error with reload and
        // manual derived-cache reset guidance. Never repair, delete, or fall
        // back to the network from an undecodable cache.
        const begun = yield* options.cache.beginSnapshot.pipe(
          Effect.mapError(toClientError),
        )
        yield* SubscriptionRef.update(state, (current) => ({
          ...current,
          loading: true,
        }))
        const raw = yield* (
          options.fetchSnapshot?.() ?? request(canonicalUrl(options.serverUrl))
        ).pipe(
          Effect.mapError((cause): DirectoryClientError =>
            typeof cause === "object" &&
            cause !== null &&
            "status" in cause &&
            cause.status === 401
              ? { _tag: "AuthRequired" }
              : { _tag: "Unavailable", cause },
          ),
        )
        const response = yield* Schema.decodeUnknownEffect(DirectoryResponse)(
          raw,
        ).pipe(
          Effect.mapError((cause): DirectoryClientError => ({
            _tag: "Unavailable",
            cause,
          })),
        )
        if (response._tag !== "Snapshot")
          return yield* Effect.fail({
            _tag: "Unavailable",
            cause: "Expected full snapshot",
          } as const)
        if (response.userId !== options.userId)
          return yield* Effect.fail({ _tag: "AccountMismatch" } as const)
        const model = yield* options.cache
          .commitSnapshot(begun, response)
          .pipe(Effect.mapError(toClientError))
        yield* SubscriptionRef.update(state, (current) => ({
          ...current,
          ...viewOf(model),
          loading: false,
          error: undefined,
        }))
      }).pipe(
        Effect.tapError((error) =>
          error._tag === "AccountMismatch"
            ? SubscriptionRef.update(state, (current) => ({
                ...current,
                loading: false,
              }))
            : SubscriptionRef.update(state, (current) => ({
                ...current,
                loading: false,
                error,
              })),
        ),
      )

    const service: ClientDirectory = {
      state,
      membership: (characterId) =>
        Effect.map(SubscriptionRef.get(state), (current) =>
          directoryMembership(current, characterId),
        ),
      query: (query) =>
        Effect.map(SubscriptionRef.get(state), (current) =>
          filterAndSortDirectory(current.rows, query),
        ),
      reload: () =>
        options.cache.load.pipe(
          Effect.tap(setModel),
          Effect.mapError(toClientError),
          Effect.asVoid,
        ),
      refreshSnapshot,
      applyLocalProjection: (characterId, presence, pendingScalar) =>
        options.cache
          .recordLocalProjection(characterId, presence, pendingScalar)
          .pipe(
            Effect.tap(setModel),
            Effect.mapError(toClientError),
            Effect.asVoid,
          ),
    }
    return service
  })
