import * as Effect from "effect/Effect"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schema from "effect/Schema"
import * as Semaphore from "effect/Semaphore"
import * as SubscriptionRef from "effect/SubscriptionRef"
import type { AccessRole } from "../auth/AccessRole.ts"
import {
  Character,
  type Character as CharacterType,
} from "../character/Character.ts"
import { request } from "../sync/serverApi.ts"
import {
  DirectoryResponse,
  DirectoryRow as DirectoryRowSchema,
  filterAndSortDirectory,
  type DirectoryQueryInput,
  type DirectoryRow,
} from "./Directory.ts"

const CachedModel = Schema.Struct({
  snapshot: Schema.Array(DirectoryRowSchema),
  snapshotKnown: Schema.optional(Schema.Boolean),
  overlays: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      row: Schema.NullOr(Character),
      pending: Schema.Boolean,
      awaitingCanonicalRevision: Schema.NullOr(Schema.Finite),
    }),
  ),
})
export type DirectoryOverlayState = {
  readonly id: string
  row: CharacterType | null
  pending: boolean
  awaitingCanonicalRevision: number | null
}
type Model = typeof CachedModel.Type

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
  readonly knownIds: Effect.Effect<ReadonlyArray<string>>
  readonly refreshSnapshot: () => Effect.Effect<void, DirectoryClientError>
  readonly applyLocalProjection: (
    characterId: string,
    character: Option.Option<Character>,
    pendingScalar: boolean,
  ) => Effect.Effect<void, DirectoryClientError>
}

const cacheKey = (serverUrl: string, userId: string) =>
  `directory-snapshot:${new URL(serverUrl).toString().replace(/\/+$/, "")}:${userId}`
const canonicalUrl = (serverUrl: string) =>
  `${serverUrl.replace(/\/+$/, "")}/directory`

const usesLocalRow = (overlay: DirectoryOverlayState) =>
  overlay.pending || overlay.awaitingCanonicalRevision !== null

export const characterForBootstrap = (
  state: DirectoryClientState,
  characterId: string,
): Character | null | undefined => {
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

const overlayRows = (model: Model): ReadonlyArray<DirectoryRow> => {
  const overlays = new Map(
    model.overlays.map((overlay) => [overlay.id, overlay]),
  )
  return model.snapshot.flatMap((serverRow) => {
    const overlay = overlays.get(serverRow.id)
    if (!overlay) return [serverRow]
    if (usesLocalRow(overlay)) {
      return overlay.row === null
        ? []
        : [{ ...overlay.row, role: serverRow.role }]
    }
    return [serverRow]
  })
}

const toState = (
  model: Model,
  loading: boolean,
  error: DirectoryClientError | undefined,
): DirectoryClientState => ({
  snapshotRows: model.snapshot,
  overlays: model.overlays,
  rows: overlayRows(model),
  pendingIds: model.overlays.filter((o) => o.pending).map((o) => o.id),
  loading,
  error,
  snapshotKnown: model.snapshotKnown ?? false,
})

export const makeClientDirectory = (options: {
  readonly serverUrl: string
  readonly userId: string
  readonly fetchSnapshot?: () => Effect.Effect<unknown, unknown>
}) =>
  Effect.gen(function* () {
    const storage = yield* KeyValueStore.KeyValueStore
    const key = cacheKey(options.serverUrl, options.userId)
    const serialized = yield* storage.get(key)
    let model: Model = { snapshot: [], overlays: [], snapshotKnown: false }
    let cacheError: DirectoryClientError | undefined
    if (serialized !== undefined) {
      const decoded = yield* Schema.decodeUnknownEffect(
        Schema.fromJsonString(CachedModel),
      )(serialized).pipe(
        Effect.match({
          onFailure: (cause) => ({ ok: false as const, cause }),
          onSuccess: (value) => ({ ok: true as const, value }),
        }),
      )
      if (decoded.ok)
        model = {
          ...decoded.value,
          snapshotKnown: decoded.value.snapshotKnown ?? true,
        }
      else cacheError = { _tag: "CacheInvalid", cause: decoded.cause }
    }
    const state = yield* SubscriptionRef.make(toState(model, false, cacheError))
    const writes = yield* Semaphore.make(1)
    let nextRevision = 0
    let issuedRequest = 0
    let appliedRequest = 0
    const persist = (next: Model) =>
      Schema.encodeEffect(Schema.fromJsonString(CachedModel))(next).pipe(
        Effect.flatMap((encoded) => storage.set(key, encoded)),
        Effect.mapError((cause) => ({ _tag: "Unavailable", cause }) as const),
      )

    const service: ClientDirectory = {
      state,
      membership: (characterId) =>
        Effect.sync(() => {
          if (!(model.snapshotKnown ?? false)) return { _tag: "Unknown" }
          const row = model.snapshot.find(
            (candidate) => candidate.id === characterId,
          )
          return row ? { _tag: "Member", role: row.role } : { _tag: "Revoked" }
        }),
      knownIds: Effect.sync(() => model.snapshot.map((r) => r.id)),
      query: (query) =>
        Effect.map(SubscriptionRef.get(state), (s) =>
          filterAndSortDirectory(s.rows, query),
        ),
      applyLocalProjection: (characterId, projected, pendingScalar) =>
        writes
          .withPermit(
            Effect.gen(function* () {
              const current = yield* SubscriptionRef.get(state)
              if (!model.snapshot.some((row) => row.id === characterId)) {
                return yield* Effect.fail({
                  _tag: "UnknownCharacter",
                  characterId,
                } as const)
              }
              const previous = model.overlays.find(
                (overlay) => overlay.id === characterId,
              )
              const nextOverlay: DirectoryOverlayState = pendingScalar
                ? {
                    id: characterId,
                    row: Option.isSome(projected) ? projected.value : null,
                    pending: true,
                    awaitingCanonicalRevision: null,
                  }
                : previous?.pending
                  ? {
                      id: characterId,
                      row: previous.row,
                      pending: false,
                      awaitingCanonicalRevision: ++nextRevision,
                    }
                  : previous && previous.awaitingCanonicalRevision !== null
                    ? { ...previous }
                    : {
                        id: characterId,
                        row: Option.isSome(projected) ? projected.value : null,
                        pending: false,
                        awaitingCanonicalRevision: null,
                      }
              const overlays = [
                ...model.overlays.filter(
                  (overlay) => overlay.id !== characterId,
                ),
                nextOverlay,
              ]
              const next = { ...model, overlays }
              yield* persist(next)
              model = next
              yield* SubscriptionRef.set(
                state,
                toState(model, current.loading, current.error),
              )
            }),
          )
          .pipe(
            Effect.mapError((cause): DirectoryClientError =>
              typeof cause === "object" &&
              cause !== null &&
              "_tag" in cause &&
              cause._tag === "UnknownCharacter"
                ? (cause as DirectoryClientError)
                : { _tag: "Unavailable", cause },
            ),
          ),
      refreshSnapshot: () => {
        const requestId = ++issuedRequest
        const startedRevisions = new Map(
          model.overlays.map((overlay) => [
            overlay.id,
            overlay.awaitingCanonicalRevision,
          ]),
        )
        return Effect.gen(function* () {
          yield* SubscriptionRef.update(state, (s) => ({ ...s, loading: true }))
          const raw = yield* (
            options.fetchSnapshot?.() ??
            request(canonicalUrl(options.serverUrl))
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
          if (response._tag !== "Snapshot") {
            return yield* Effect.fail({
              _tag: "Unavailable",
              cause: "Expected full snapshot",
            } as const)
          }
          if (response.userId !== options.userId)
            return yield* Effect.fail({ _tag: "AccountMismatch" } as const)
          yield* writes.withPermit(
            Effect.gen(function* () {
              if (requestId < appliedRequest) return
              appliedRequest = requestId
              const authorized = new Set(response.rows.map((row) => row.id))
              const overlays = model.overlays.flatMap((overlay) => {
                if (!authorized.has(overlay.id)) return []
                const started = startedRevisions.get(overlay.id)
                if (
                  !overlay.pending &&
                  overlay.awaitingCanonicalRevision !== null &&
                  started === overlay.awaitingCanonicalRevision
                )
                  return []
                return [overlay]
              })
              const next: Model = {
                snapshot: response.rows,
                overlays,
                snapshotKnown: true,
              }
              yield* persist(next)
              model = next
              yield* SubscriptionRef.set(
                state,
                toState(model, false, undefined),
              )
            }),
          )
        }).pipe(
          Effect.tapError((error) =>
            error._tag === "AccountMismatch"
              ? SubscriptionRef.update(state, (s) => ({ ...s, loading: false }))
              : SubscriptionRef.update(state, (s) => ({
                  ...s,
                  loading: false,
                  error,
                })),
          ),
        )
      },
    }
    return service
  })
