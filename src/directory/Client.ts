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
  /** Increases only when a complete, validated snapshot is accepted. */
  readonly snapshotRevision: number
  /** Latest refresh started, including requests that later fail. */
  readonly snapshotAttempt: number
}

export type Membership =
  | { readonly _tag: "Unconfirmed" }
  | {
      readonly _tag: "ConfirmedMember"
      readonly role: AccessRole
      readonly revision: number
    }
  | { readonly _tag: "ConfirmedNoAccess"; readonly revision: number }

export interface ClientDirectory {
  readonly state: SubscriptionRef.SubscriptionRef<DirectoryClientState>
  readonly membership: (characterId: string) => Effect.Effect<Membership>
  readonly query: (
    query: DirectoryQueryInput,
  ) => Effect.Effect<ReadonlyArray<DirectoryRow>>
  readonly knownIds: Effect.Effect<ReadonlyArray<string>>
  readonly refreshSnapshot: Effect.Effect<void, DirectoryClientError>
  readonly applyLocalProjection: (
    characterId: string,
    character: Option.Option<Character>,
    pendingScalar: boolean,
  ) => Effect.Effect<void, DirectoryClientError>
  readonly clearLocalProjection: (
    characterId: string,
  ) => Effect.Effect<void, DirectoryClientError>
}

const cacheKey = (serverUrl: string, userId: string) =>
  `directory-snapshot:${new URL(serverUrl).toString().replace(/\/+$/, "")}:${userId}`
const canonicalUrl = (serverUrl: string) =>
  `${serverUrl.replace(/\/+$/, "")}/directory`

const usesLocalRow = (overlay: DirectoryOverlayState) =>
  overlay.pending || overlay.awaitingCanonicalRevision !== null

const sameCharacter = (
  left: CharacterType | null,
  right: CharacterType | null,
) =>
  left === right ||
  (left !== null &&
    right !== null &&
    left.id === right.id &&
    left.name === right.name &&
    left.species === right.species &&
    left.status === right.status &&
    left.isArchived === right.isArchived)

const sameOverlay = (
  left: DirectoryOverlayState,
  right: DirectoryOverlayState,
) =>
  left.id === right.id &&
  left.pending === right.pending &&
  left.awaitingCanonicalRevision === right.awaitingCanonicalRevision &&
  sameCharacter(left.row, right.row)

export const characterForBootstrap = (
  state: DirectoryClientState,
  characterId: string,
): Character | null | undefined => {
  const overlay = state.overlays.find((row) => row.id === characterId)
  if (overlay !== undefined && usesLocalRow(overlay)) return overlay.row
  const row = state.snapshotRows.find(
    (candidate) => candidate.id === characterId,
  )
  if (row === undefined) return undefined
  const { id, name, species, status, isArchived } = row
  return { id, name, species, status, isArchived }
}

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
  snapshotRevision: number,
  snapshotAttempt: number,
): DirectoryClientState => ({
  snapshotRows: model.snapshot,
  overlays: model.overlays,
  rows: overlayRows(model),
  pendingIds: model.overlays.filter((o) => o.pending).map((o) => o.id),
  loading,
  error,
  snapshotKnown: model.snapshotKnown ?? false,
  snapshotRevision,
  snapshotAttempt,
})

/**
 * Drops one character's persisted local projection without touching the server
 * snapshot. The dev-only discard uses this exact account/character address so a
 * reload cannot bootstrap the discarded value from an earlier journal.
 */
export const clearCachedLocalProjection = (options: {
  readonly serverUrl: string
  readonly userId: string
  readonly characterId: string
}) =>
  Effect.gen(function* () {
    const storage = yield* KeyValueStore.KeyValueStore
    const key = cacheKey(options.serverUrl, options.userId)
    const serialized = yield* storage.get(key)
    if (serialized === undefined) return
    const decoded = yield* Schema.decodeEffect(
      Schema.fromJsonString(CachedModel),
    )(serialized).pipe(
      Effect.match({
        onFailure: () => undefined,
        onSuccess: (value) => value,
      }),
    )
    if (decoded === undefined) {
      yield* storage.remove(key)
      return
    }
    const overlays = decoded.overlays.filter(
      (overlay) => overlay.id !== options.characterId,
    )
    if (overlays.length === decoded.overlays.length) return
    const encoded = yield* Schema.encodeEffect(
      Schema.fromJsonString(CachedModel),
    )({ ...decoded, overlays })
    yield* storage.set(key, encoded)
  }).pipe(Effect.orDie)

export const makeClientDirectory = (options: {
  readonly serverUrl: string
  readonly userId: string
  readonly fetchSnapshot?: () => Effect.Effect<unknown, DirectoryClientError>
}) =>
  Effect.gen(function* () {
    const storage = yield* KeyValueStore.KeyValueStore
    const key = cacheKey(options.serverUrl, options.userId)
    const serialized = yield* storage.get(key)
    let model: Model = { snapshot: [], overlays: [], snapshotKnown: false }
    let cacheError: DirectoryClientError | undefined
    if (serialized !== undefined) {
      const decoded = yield* Schema.decodeEffect(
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
    let snapshotRevision = 0
    let snapshotAttempt = 0
    const state = yield* SubscriptionRef.make(
      toState(model, false, cacheError, snapshotRevision, snapshotAttempt),
    )
    const writes = yield* Semaphore.make(1)
    let nextRevision = 0
    let issuedRequest = 0
    let appliedRequest = 0
    const persist = (next: Model) =>
      Schema.encodeEffect(Schema.fromJsonString(CachedModel))(next).pipe(
        Effect.flatMap((encoded) => storage.set(key, encoded)),
        Effect.mapError((cause) => ({ _tag: "Unavailable", cause }) as const),
      )
    // The injected seam already yields a normalized client error; the network
    // path normalizes its transport failure (including 401) at the same boundary.
    const fetchSnapshot =
      options.fetchSnapshot ??
      (() =>
        request(canonicalUrl(options.serverUrl)).pipe(
          Effect.mapError((cause): DirectoryClientError =>
            typeof cause === "object" &&
            cause !== null &&
            "status" in cause &&
            cause.status === 401
              ? { _tag: "AuthRequired" }
              : { _tag: "Unavailable", cause },
          ),
        ))

    const refreshSnapshot = Effect.suspend(() => {
      const requestId = ++issuedRequest
      snapshotAttempt = requestId
      const startedRevisions = new Map(
        model.overlays.map((overlay) => [
          overlay.id,
          overlay.awaitingCanonicalRevision,
        ]),
      )
      return Effect.gen(function* () {
        yield* SubscriptionRef.update(state, (s) => ({
          ...s,
          loading: true,
          snapshotAttempt,
        }))
        const raw = yield* fetchSnapshot()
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
            snapshotRevision = requestId
            yield* SubscriptionRef.set(
              state,
              toState(
                model,
                false,
                undefined,
                snapshotRevision,
                snapshotAttempt,
              ),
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
    })

    const service: ClientDirectory = {
      state,
      membership: (characterId) =>
        Effect.sync(() => {
          if (snapshotRevision === 0) return { _tag: "Unconfirmed" }
          const row = model.snapshot.find(
            (candidate) => candidate.id === characterId,
          )
          return row
            ? {
                _tag: "ConfirmedMember",
                role: row.role,
                revision: snapshotRevision,
              }
            : { _tag: "ConfirmedNoAccess", revision: snapshotRevision }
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
              // A projection can only be local while the journal still holds
              // the scalar entries that produced it. When those entries are
              // gone (a discarded generation, another tab's reset, or the
              // dev-only debug discard), the persisted overlay is stale and
              // must not be reused for bootstrap or upload decisions.
              const nextOverlay: DirectoryOverlayState | undefined =
                pendingScalar
                  ? {
                      id: characterId,
                      row: Option.isSome(projected) ? projected.value : null,
                      pending: true,
                      awaitingCanonicalRevision: null,
                    }
                  : Option.isNone(projected)
                    ? undefined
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
                            row: projected.value,
                            pending: false,
                            awaitingCanonicalRevision: null,
                          }
              if (
                nextOverlay === undefined
                  ? previous === undefined
                  : previous !== undefined && sameOverlay(previous, nextOverlay)
              )
                return
              const overlays = [
                ...model.overlays.filter(
                  (overlay) => overlay.id !== characterId,
                ),
                ...(nextOverlay === undefined ? [] : [nextOverlay]),
              ]
              const next = { ...model, overlays }
              yield* persist(next)
              model = next
              yield* SubscriptionRef.set(
                state,
                toState(
                  model,
                  current.loading,
                  current.error,
                  snapshotRevision,
                  snapshotAttempt,
                ),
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
      clearLocalProjection: (characterId) =>
        writes
          .withPermit(
            Effect.gen(function* () {
              const current = yield* SubscriptionRef.get(state)
              const next = {
                ...model,
                overlays: model.overlays.filter(
                  (overlay) => overlay.id !== characterId,
                ),
              }
              if (next.overlays.length === model.overlays.length) return
              yield* persist(next)
              model = next
              yield* SubscriptionRef.set(
                state,
                toState(
                  model,
                  current.loading,
                  current.error,
                  snapshotRevision,
                  snapshotAttempt,
                ),
              )
            }),
          )
          .pipe(
            Effect.mapError(
              (cause) => ({ _tag: "Unavailable", cause }) as const,
            ),
          ),
      refreshSnapshot,
    }
    return service
  })
