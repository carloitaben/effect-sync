import { describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import * as Queue from "effect/Queue"
import * as SubscriptionRef from "effect/SubscriptionRef"
import type { SyncState } from "../src/character/CharacterReplica.ts"
import { makeClientDirectory } from "../src/directory/Client.ts"
import * as DirectoryRuntime from "../src/directory/Runtime.ts"
import {
  makeTestCache,
  snapshotOf,
  uniqueDatabase,
} from "./directory-cache-harness.ts"
import { check, eventually } from "./harness.ts"

const fox = {
  id: "fox",
  name: "Fox",
  species: "red fox",
  status: "draft" as const,
  isArchived: false,
  role: "owner" as const,
}
const character = {
  id: "fox",
  name: "Canonical after ack",
  species: "red fox",
  status: "draft" as const,
  isArchived: false,
}

const syncOf = (): SyncState => ({
  wantsOnline: true,
  connection: "connected",
  pending: 0,
  lastSyncAt: undefined,
  lastProgressAt: undefined,
})

const deferredFetch = () =>
  Effect.gen(function* () {
    const started = yield* Queue.unbounded<number>()
    const waiting: Array<Deferred.Deferred<unknown>> = []
    const fetchSnapshot = () =>
      Effect.gen(function* () {
        const deferred = yield* Deferred.make<unknown>()
        waiting.push(deferred)
        yield* Queue.offer(started, waiting.length - 1)
        return yield* Deferred.await(deferred)
      })
    return { started, waiting, fetchSnapshot }
  })

describe("active-character directory binding", () => {
  it.live(
    "refreshes after an acknowledged commit and rejects the older in-flight response",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("binding-ack"),
          })
          const initial = yield* makeClientDirectory({
            serverUrl: "https://example.test",
            userId: "alice",
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* initial.refreshSnapshot()

          const fetches = yield* deferredFetch()
          const client = yield* makeClientDirectory({
            serverUrl: "https://example.test",
            userId: "alice",
            cache: (yield* makeTestCache({ database })).cache,
            fetchSnapshot: fetches.fetchSnapshot,
          })
          const refreshes = yield* Queue.unbounded<void>()
          const scalarCommits = yield* SubscriptionRef.make(0)
          const sync = yield* SubscriptionRef.make<SyncState>(syncOf())
          const pending = yield* SubscriptionRef.make(false)
          const directory = {
            service: client,
            readPendingScalar: () => SubscriptionRef.get(pending),
            reportFailure: (cause: unknown) =>
              SubscriptionRef.update(client.state, (state) => ({
                ...state,
                error: { _tag: "Unavailable" as const, cause },
              })),
            publishProjection: () => Effect.void,
            refresh: () =>
              Effect.gen(function* () {
                yield* client.refreshSnapshot().pipe(Effect.ignore)
                yield* Queue.offer(refreshes, undefined)
              }),
          }

          yield* Effect.forkScoped(
            DirectoryRuntime.bindActiveCharacter(
              directory,
              {
                scalarCommits: SubscriptionRef.get(scalarCommits),
                scalarCommitChanges: SubscriptionRef.changes(scalarCommits),
                syncChanges: SubscriptionRef.changes(sync),
                readPersistedPresence: Effect.succeed({
                  _tag: "base",
                  row: character,
                }),
              },
              "fox",
            ).pipe(Effect.andThen(Effect.never)),
          )
          yield* Effect.yieldNow
          expect((yield* SubscriptionRef.get(client.state)).rows[0]?.name).toBe(
            "Fox",
          )

          // This request began before the local commit and can only return the
          // old canonical row.
          yield* client.refreshSnapshot().pipe(Effect.forkScoped)
          const preEditRequest = yield* Queue.take(fetches.started)

          yield* SubscriptionRef.set(scalarCommits, 1)
          yield* Effect.yieldNow
          const postAckRequest = yield* Queue.take(fetches.started)
          expect(postAckRequest).not.toBe(preEditRequest)

          // The post-ack request is causally later and returns first. The older
          // response must not replace its canonical result when it arrives.
          yield* Deferred.succeed(
            fetches.waiting[postAckRequest]!,
            snapshotOf("alice", fox),
          )
          yield* Queue.take(refreshes)
          yield* Deferred.succeed(
            fetches.waiting[preEditRequest]!,
            snapshotOf("alice", fox),
          )
          yield* Effect.yieldNow
          expect((yield* SubscriptionRef.get(client.state)).rows[0]?.name).toBe(
            "Fox",
          )
        }),
      ),
  )

  it.live(
    "records a pending local presence and settles it after the ack refresh",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("binding-pending"),
          })
          const initial = yield* makeClientDirectory({
            serverUrl: "https://example.test",
            userId: "alice",
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* initial.refreshSnapshot()

          const local = { ...character, name: "Local pending edit" }
          const canonical = { ...fox, name: "Canonical after ack" }
          let server = canonical
          const client = yield* makeClientDirectory({
            serverUrl: "https://example.test",
            userId: "alice",
            cache: (yield* makeTestCache({ database })).cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", server)),
          })
          const scalarCommits = yield* SubscriptionRef.make(1)
          const sync = yield* SubscriptionRef.make<SyncState>(syncOf())
          const pending = yield* SubscriptionRef.make(true)
          const presence = yield* SubscriptionRef.make<{
            _tag: "base"
            row: typeof local
          }>({ _tag: "base", row: local })
          const directory = {
            service: client,
            readPendingScalar: () => SubscriptionRef.get(pending),
            reportFailure: (cause: unknown) =>
              SubscriptionRef.update(client.state, (state) => ({
                ...state,
                error: { _tag: "Unavailable" as const, cause },
              })),
            publishProjection: () => Effect.void,
            refresh: () => client.refreshSnapshot().pipe(Effect.ignore),
          }

          yield* Effect.forkScoped(
            DirectoryRuntime.bindActiveCharacter(
              directory,
              {
                scalarCommits: SubscriptionRef.get(scalarCommits),
                scalarCommitChanges: SubscriptionRef.changes(scalarCommits),
                syncChanges: SubscriptionRef.changes(sync),
                readPersistedPresence: SubscriptionRef.get(presence),
              },
              "fox",
            ).pipe(Effect.andThen(Effect.never)),
          )
          yield* eventually(
            check(() =>
              expect(
                Effect.runSync(SubscriptionRef.get(client.state)).pendingIds,
              ).toEqual(["fox"]),
            ),
          )
          let state = yield* SubscriptionRef.get(client.state)
          expect(state.rows[0]).toMatchObject({
            name: "Local pending edit",
            role: "owner",
          })
          expect(state.pendingIds).toEqual(["fox"])

          // Acknowledged: the next reconcile turns pending into awaiting canonical
          // and schedules the canonical snapshot refresh.
          yield* SubscriptionRef.set(pending, false)
          server = canonical
          yield* SubscriptionRef.set(sync, { ...syncOf(), pending: 0 })
          yield* eventually(
            check(() => {
              const current = Effect.runSync(SubscriptionRef.get(client.state))
              const overlay = current.overlays.find((row) => row.id === "fox")
              expect(overlay?.pending).toBe(false)
              expect(overlay?.awaitingCanonicalRevision).not.toBeNull()
            }),
          )
          state = yield* SubscriptionRef.get(client.state)
          const overlay = state.overlays.find((row) => row.id === "fox")
          expect(overlay).toMatchObject({
            pending: false,
            row: { name: "Local pending edit" },
          })
          expect(overlay?.awaitingCanonicalRevision).not.toBeNull()
        }),
      ),
  )

  it.live(
    "projects an unacknowledged persisted removal on activation without a local commit",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache } = yield* makeTestCache({
            database: uniqueDatabase("binding-restore-removal"),
          })
          const client = yield* makeClientDirectory({
            serverUrl: "https://example.test",
            userId: "alice",
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* client.refreshSnapshot()

          const scalarCommits = yield* SubscriptionRef.make(0)
          const sync = yield* SubscriptionRef.make<SyncState>(syncOf())
          const directory = {
            service: client,
            readPendingScalar: () => Effect.succeed(true),
            reportFailure: (cause: unknown) =>
              SubscriptionRef.update(client.state, (state) => ({
                ...state,
                error: { _tag: "Unavailable" as const, cause },
              })),
            publishProjection: () => Effect.void,
            refresh: () => client.refreshSnapshot().pipe(Effect.ignore),
          }

          yield* Effect.forkScoped(
            DirectoryRuntime.bindActiveCharacter(
              directory,
              {
                scalarCommits: SubscriptionRef.get(scalarCommits),
                scalarCommitChanges: SubscriptionRef.changes(scalarCommits),
                syncChanges: SubscriptionRef.changes(sync),
                readPersistedPresence: Effect.succeed({ _tag: "removed" }),
              },
              "fox",
            ).pipe(Effect.andThen(Effect.never)),
          )

          // An out-of-band journal removal imported by a peer is unacknowledged
          // after reload; the canonical snapshot still lists fox. Activation must
          // project the persisted removal into the cache instead of showing it.
          yield* eventually(
            check(() =>
              expect(
                Effect.runSync(SubscriptionRef.get(client.state)).rows,
              ).toEqual([]),
            ),
          )
          expect(
            Effect.runSync(SubscriptionRef.get(client.state)).pendingIds,
          ).toEqual(["fox"])
        }),
      ),
  )

  it.live(
    "settles a persisted pending overlay after reload without a new local commit",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { cache, database } = yield* makeTestCache({
            database: uniqueDatabase("binding-reload-ack"),
          })
          const writer = yield* makeClientDirectory({
            serverUrl: "https://example.test",
            userId: "alice",
            cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          yield* writer.refreshSnapshot()
          // This is the committed write path: the pending row is durable before
          // the command completes, so a reload sees it without a local commit.
          yield* writer.applyLocalProjection(
            "fox",
            { _tag: "base", row: { ...character, name: "Offline Fox" } },
            true,
          )

          const reopened = yield* makeClientDirectory({
            serverUrl: "https://example.test",
            userId: "alice",
            cache: (yield* makeTestCache({ database })).cache,
            fetchSnapshot: () => Effect.succeed(snapshotOf("alice", fox)),
          })
          expect(
            (yield* SubscriptionRef.get(reopened.state)).pendingIds,
          ).toEqual(["fox"])
          const scalarCommits = yield* SubscriptionRef.make(0)
          const sync = yield* SubscriptionRef.make<SyncState>(syncOf())
          const pending = yield* SubscriptionRef.make(true)
          yield* Effect.forkScoped(
            DirectoryRuntime.bindActiveCharacter(
              {
                service: reopened,
                readPendingScalar: () => SubscriptionRef.get(pending),
                reportFailure: (cause: unknown) =>
                  SubscriptionRef.update(reopened.state, (state) => ({
                    ...state,
                    error: { _tag: "Unavailable" as const, cause },
                  })),
                publishProjection: () => Effect.void,
                refresh: () => reopened.refreshSnapshot().pipe(Effect.ignore),
              },
              {
                scalarCommits: SubscriptionRef.get(scalarCommits),
                scalarCommitChanges: SubscriptionRef.changes(scalarCommits),
                syncChanges: SubscriptionRef.changes(sync),
                readPersistedPresence: Effect.succeed({
                  _tag: "base",
                  row: { ...character, name: "Offline Fox" },
                }),
              },
              "fox",
            ).pipe(Effect.andThen(Effect.never)),
          )

          // The server acknowledged the entry after the reload. The persisted
          // pending overlay must become awaiting canonical rather than staying
          // pending forever.
          yield* SubscriptionRef.set(pending, false)
          yield* SubscriptionRef.set(sync, { ...syncOf(), pending: 0 })
          yield* eventually(
            check(() => {
              const current = Effect.runSync(
                SubscriptionRef.get(reopened.state),
              )
              const overlay = current.overlays.find((row) => row.id === "fox")
              expect(overlay?.pending).toBe(false)
              expect(overlay?.awaitingCanonicalRevision).not.toBeNull()
            }),
          )
        }),
      ),
  )
})
