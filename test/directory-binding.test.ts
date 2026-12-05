import { describe, expect, it } from "@effect/vitest"
import * as Clock from "effect/Clock"
import * as Effect from "effect/Effect"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Queue from "effect/Queue"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { TestClock } from "effect/testing"
import { makeClientDirectory } from "../src/directory/Client.ts"
import * as DirectoryRuntime from "../src/directory/Runtime.ts"
import type { SyncState } from "../src/sync/CharacterReplica.ts"
import type { CharacterRuntime } from "../src/sync/CharacterRuntime.ts"

const memory = () => {
  const values = new Map<string, string>()
  const service = KeyValueStore.makeStringOnly({
    get: (key) => Effect.sync(() => values.get(key)),
    set: (key, value) => Effect.sync(() => void values.set(key, value)),
    remove: (key) => Effect.sync(() => void values.delete(key)),
    clear: Effect.sync(() => values.clear()),
    size: Effect.sync(() => values.size),
    keys: Effect.sync(() => [...values.keys()]),
  })
  return Layer.succeed(KeyValueStore.KeyValueStore, service)
}

const fox = {
  id: "fox",
  name: "Fox",
  species: "red fox",
  status: "draft" as const,
  isArchived: false,
  role: "owner" as const,
}

const snapshot = (row: typeof fox) => ({
  _tag: "Snapshot" as const,
  userId: "alice",
  rows: [row],
})

describe("active-character directory binding", () => {
  it.effect(
    "refreshes after an acknowledged commit even when the binder first reads it as non-pending",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const requests = yield* Queue.unbounded<number>()
          const refreshes = yield* Queue.unbounded<void>()
          const responses = new Map<number, (value: unknown) => void>()
          let deferred = false
          let requestCount = 0
          const service = yield* makeClientDirectory({
            serverUrl: "https://example.test",
            userId: "alice",
            fetchSnapshot: () => {
              if (!deferred) return Effect.succeed(snapshot(fox))
              return Effect.callback<unknown, never>((resume) => {
                const requestId = ++requestCount
                responses.set(requestId, (value) =>
                  resume(Effect.succeed(value)),
                )
                Queue.offerUnsafe(requests, requestId)
              })
            },
          }).pipe(Effect.provide(memory()))

          yield* service.refreshSnapshot
          deferred = true

          // scalarCommits starts at zero for every CharacterReplica activation
          // and increments for local scalar writes.
          const scalarCommits = yield* SubscriptionRef.make(0)
          const sync = yield* SubscriptionRef.make<SyncState>({
            wantsOnline: true,
            connection: "connected",
            pending: 0,
            lastSyncAt: undefined,
            lastProgressAt: undefined,
          })
          let reads = 0
          const localCharacter = {
            id: "fox",
            name: "Canonical after ack",
            species: "red fox",
            status: "draft" as const,
            isArchived: false,
          }
          const directory = {
            service,
            reader: {
              read: () =>
                Effect.sync(() => {
                  reads += 1
                  return {
                    _tag: "Cached" as const,
                    character: Option.some(localCharacter),
                    pendingScalar: false,
                  }
                }),
            },
            reportFailure: (cause: unknown) =>
              SubscriptionRef.update(service.state, (state) => ({
                ...state,
                error: { _tag: "Unavailable" as const, cause },
              })),
            publishProjection: () => Effect.void,
            refresh: () =>
              Effect.gen(function* () {
                yield* service.refreshSnapshot.pipe(Effect.ignore)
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
                journalEmpty: Effect.succeed(false),
                countPending: Effect.succeed(0),
              },
              "fox",
            ).pipe(Effect.andThen(Effect.never)),
          )

          yield* TestClock.adjust("1 second")
          expect(reads).toBe(1)
          expect(requestCount).toBe(0)

          // This request began before the local commit and can only return the
          // old canonical row.
          const preEditRequest = yield* Effect.forkScoped(
            service.refreshSnapshot,
          )
          const preEditRequestId = yield* Queue.take(requests)
          expect(preEditRequestId).toBe(1)

          // The local commit is already acknowledged when its first journal
          // read runs, so the reader never observes pendingScalar: true.
          yield* SubscriptionRef.set(scalarCommits, 1)
          yield* TestClock.adjust("1 second")
          expect(requestCount).toBe(2)
          const postAckRequestId = yield* Queue.take(requests)
          expect(postAckRequestId).toBe(2)

          // The post-ack request is causally later and returns first. The older
          // response must not replace its canonical result when it eventually
          // arrives.
          responses.get(2)?.(snapshot({ ...fox, name: "Canonical after ack" }))
          yield* Queue.take(refreshes)
          responses.get(1)?.(snapshot(fox))
          yield* Fiber.join(preEditRequest)

          const state = yield* SubscriptionRef.get(service.state)
          expect(state.rows).toEqual([{ ...fox, name: "Canonical after ack" }])
          expect(state.pendingIds).toEqual([])
        }),
      ).pipe(Effect.provide(TestClock.layer())),
  )

  it.effect("keeps acknowledged commit evidence across a NotCached retry", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let canonical = fox
        const service = yield* makeClientDirectory({
          serverUrl: "https://example.test",
          userId: "alice",
          fetchSnapshot: () => Effect.succeed(snapshot(canonical)),
        }).pipe(Effect.provide(memory()))
        yield* service.refreshSnapshot
        canonical = { ...fox, name: "Canonical after ack" }

        const scalarCommits = yield* SubscriptionRef.make(1)
        const sync = yield* SubscriptionRef.make<SyncState>({
          wantsOnline: true,
          connection: "connected",
          pending: 0,
          lastSyncAt: undefined,
          lastProgressAt: undefined,
        })
        const reads = yield* Queue.unbounded<number>()
        let readCount = 0
        let refreshCount = 0
        const directory = {
          service,
          reader: {
            read: () =>
              Effect.gen(function* () {
                const attempt = ++readCount
                Queue.offerUnsafe(reads, attempt)
                const now = yield* Clock.currentTimeMillis
                return now < 1_000
                  ? ({ _tag: "NotCached" } as const)
                  : {
                      _tag: "Cached" as const,
                      character: Option.some({
                        id: "fox",
                        name: "Canonical after ack",
                        species: "red fox",
                        status: "draft" as const,
                        isArchived: false,
                      }),
                      pendingScalar: false,
                    }
              }),
          },
          reportFailure: (cause: unknown) =>
            SubscriptionRef.update(service.state, (state) => ({
              ...state,
              error: { _tag: "Unavailable" as const, cause },
            })),
          publishProjection: () => Effect.void,
          refresh: () =>
            Effect.gen(function* () {
              refreshCount += 1
              yield* service.refreshSnapshot.pipe(Effect.ignore)
            }),
        }

        yield* Effect.forkScoped(
          DirectoryRuntime.bindActiveCharacter(
            directory,
            {
              scalarCommits: SubscriptionRef.get(scalarCommits),
              scalarCommitChanges: SubscriptionRef.changes(scalarCommits),
              syncChanges: SubscriptionRef.changes(sync),
              journalEmpty: Effect.succeed(false),
              countPending: Effect.succeed(0),
            },
            "fox",
          ).pipe(Effect.andThen(Effect.never)),
        )

        const firstRead = yield* Queue.take(reads)
        expect(firstRead).toBe(1)
        yield* TestClock.adjust("0 seconds")
        expect(refreshCount).toBe(0)
        yield* TestClock.adjust("1 second")
        expect(refreshCount).toBe(1)

        const state = yield* SubscriptionRef.get(service.state)
        expect(state.rows).toEqual([{ ...fox, name: "Canonical after ack" }])
        expect(state.pendingIds).toEqual([])
      }),
    ).pipe(Effect.provide(TestClock.layer())),
  )
})

describe("destructive access gating", () => {
  type GateEvent =
    | { readonly kind: "allow"; readonly allowed: boolean }
    | {
        readonly kind: "resolved"
        readonly access: DirectoryRuntime.ResolvedEditorAccess
      }

  const fixture = (journalEmpty: boolean) =>
    Effect.gen(function* () {
      const events = yield* Queue.unbounded<GateEvent>()
      const state = yield* SubscriptionRef.make({
        snapshotRows: [],
        overlays: [],
        rows: [],
        pendingIds: [],
        error: undefined,
        loading: false,
        snapshotKnown: true,
        snapshotRevision: 1,
        snapshotAttempt: 1,
      })
      const directory = {
        service: {
          state,
          membership: () =>
            Effect.succeed({
              _tag: "ConfirmedMember" as const,
              role: "viewer" as const,
              revision: 1,
            }),
          applyLocalProjection: () => Effect.void,
          clearLocalProjection: () => Effect.void,
          query: () => Effect.succeed([]),
          knownIds: Effect.succeed([]),
          refreshSnapshot: Effect.void,
        },
        reader: { read: () => Effect.succeed({ _tag: "NotCached" as const }) },
        refresh: () => Effect.void,
        project: () => Effect.void,
        reportFailure: () => Effect.void,
        publishProjection: () => Effect.void,
        publishReset: () => Effect.void,
        clearCharacterProjection: () => Effect.void,
      } as unknown as DirectoryRuntime.DirectoryRuntime
      const replica = {
        countPending: Effect.fail("inspection failed"),
        journalEmpty: Effect.succeed(journalEmpty),
        setAccessAllowed: (allowed: boolean) =>
          Queue.offer(events, { kind: "allow" as const, allowed }),
        scalarCommits: Effect.succeed(0),
        scalarCommitChanges: Stream.empty,
        syncChanges: Stream.empty,
      } as unknown as CharacterRuntime
      yield* DirectoryRuntime.observeActiveCharacter({
        replica,
        characterId: "fox",
        directories: Stream.make(AsyncResult.success(directory)),
        authority: Stream.make(
          Option.some({
            _tag: "Current" as const,
            permission: {
              _tag: "Member" as const,
              role: "owner" as const,
              refreshError: undefined,
            },
          }),
        ),
        onResolvedAccess: (access) =>
          Queue.offer(events, { kind: "resolved" as const, access }),
      })
      const take = () => Queue.take(events)
      const takeConfirmed = Effect.gen(function* () {
        const seen: Array<GateEvent> = []
        while (true) {
          const event = yield* take()
          seen.push(event)
          if (
            event.kind === "resolved" &&
            event.access.accessLoss === "Confirmed"
          ) {
            return { seen, access: event.access }
          }
        }
      })
      return { takeConfirmed }
    })

  it.live(
    "denies before a failing inspection and still reports the confirmed loss",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { takeConfirmed } = yield* fixture(false)
          const { seen } = yield* takeConfirmed
          expect(seen.slice(-2)).toMatchObject([
            { kind: "allow", allowed: false },
            { kind: "resolved", access: { accessLoss: "Confirmed" } },
          ])
        }),
      ),
  )

  it.live(
    "re-enables a read-only viewer after the rebuilt journal is empty",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { takeConfirmed } = yield* fixture(true)
          const { seen } = yield* takeConfirmed
          expect(seen.slice(-3)).toMatchObject([
            { kind: "allow", allowed: false },
            { kind: "allow", allowed: true },
            { kind: "resolved", access: { accessLoss: "Confirmed" } },
          ])
        }),
      ),
  )
})
