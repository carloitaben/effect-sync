import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import { IdentityLockUnavailable } from "./ReplicaPlatform.ts"

export interface LockManager {
  readonly request: <A>(
    name: string,
    options: {
      readonly mode: "shared" | "exclusive"
      readonly signal?: AbortSignal
    },
    callback: () => A | PromiseLike<A>,
  ) => Promise<A>
}

/** Run an effect inside a browser lock without releasing it before Effect cleanup completes. */
export const withLock = <A, E, R>(
  locks: LockManager | undefined,
  name: string,
  mode: "shared" | "exclusive",
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E | IdentityLockUnavailable, R> =>
  Effect.context<R>().pipe(
    Effect.flatMap((context) =>
      Effect.callback<A, E | IdentityLockUnavailable, R>((resume, signal) => {
        if (locks === undefined) {
          resume(
            Effect.fail(
              new IdentityLockUnavailable({
                account: name,
                cause: new Error("Web Locks API is unavailable"),
              }),
            ),
          )
          return
        }
        void locks
          .request(name, { mode, signal }, async () => {
            const exit = await Effect.runPromiseExitWith(context)(effect, {
              signal,
            })
            resume(
              Exit.match(exit, {
                onFailure: Effect.failCause,
                onSuccess: Effect.succeed,
              }),
            )
          })
          .catch((cause: unknown) => {
            if (!signal.aborted) {
              resume(
                Effect.fail(
                  new IdentityLockUnavailable({ account: name, cause }),
                ),
              )
            }
          })
      }),
    ),
  )

export type ReplicaGeneration = string

export class ReplicaGenerationInvalid extends Data.TaggedError(
  "ReplicaGenerationInvalid",
)<{
  readonly logicalName: string
  readonly value: string
}> {}

export interface ReplicaGenerationStore {
  readonly read: (logicalName: string) => Promise<ReplicaGeneration | undefined>
  readonly write: (
    logicalName: string,
    generation: ReplicaGeneration,
  ) => Promise<void>
}

const readGeneration = (
  store: ReplicaGenerationStore,
  logicalName: string,
): Effect.Effect<ReplicaGeneration, ReplicaGenerationInvalid> =>
  Effect.tryPromise({
    try: async () => {
      const generation = (await store.read(logicalName)) ?? "0"
      if (!/^(0|[1-9]\d*)$/.test(generation)) {
        throw new ReplicaGenerationInvalid({ logicalName, value: generation })
      }
      return generation
    },
    catch: (cause) =>
      cause instanceof ReplicaGenerationInvalid
        ? cause
        : new ReplicaGenerationInvalid({
            logicalName,
            value: `metadata read failed: ${String(cause)}`,
          }),
  })

export interface ReplicaGenerationLease {
  readonly generation: ReplicaGeneration
  readonly database: string
}

export const openReplicaGeneration = (
  locks: LockManager | undefined,
  store: ReplicaGenerationStore,
  logicalName: string,
): Effect.Effect<
  ReplicaGenerationLease,
  IdentityLockUnavailable | ReplicaGenerationInvalid
> =>
  withLock<
    ReplicaGenerationLease,
    IdentityLockUnavailable | ReplicaGenerationInvalid,
    never
  >(
    locks,
    `replica:${logicalName}`,
    "shared",
    readGeneration(store, logicalName).pipe(
      Effect.map((generation) => ({
        generation,
        database: `${logicalName}:${generation}`,
      })),
    ),
  )

export const withReplicaLease = <A, E, R>(
  locks: LockManager | undefined,
  store: ReplicaGenerationStore,
  logicalName: string,
  lease: ReplicaGenerationLease,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<
  A,
  E | IdentityLockUnavailable | ReplicaGenerationInvalid,
  R
> =>
  withLock<A, E | IdentityLockUnavailable | ReplicaGenerationInvalid, R>(
    locks,
    `replica:${logicalName}`,
    "shared",
    readGeneration(store, logicalName).pipe(
      Effect.flatMap(
        (generation): Effect.Effect<A, E | IdentityLockUnavailable, R> =>
          generation === lease.generation &&
          lease.database === `${logicalName}:${generation}`
            ? effect
            : Effect.fail(
                new IdentityLockUnavailable({
                  account: logicalName,
                  cause: "Replica generation lease is stale",
                }),
              ),
      ),
    ),
  )

/** Fenced shared access: generation lookup and use happen under the same lock. */
export const withReplicaGeneration = <A, E, R>(
  locks: LockManager | undefined,
  store: ReplicaGenerationStore,
  logicalName: string,
  effect: (
    database: string,
    generation: ReplicaGeneration,
  ) => Effect.Effect<A, E, R>,
): Effect.Effect<
  A,
  E | IdentityLockUnavailable | ReplicaGenerationInvalid,
  R
> =>
  withLock(
    locks,
    `replica:${logicalName}`,
    "shared",
    readGeneration(store, logicalName).pipe(
      Effect.flatMap((generation) =>
        effect(`${logicalName}:${generation}`, generation),
      ),
    ),
  )

/** Exclusive reset advances generation so stale replicas cannot write the new database. */
export const resetReplicaGeneration = (
  locks: LockManager | undefined,
  store: ReplicaGenerationStore,
  logicalName: string,
): Effect.Effect<
  ReplicaGeneration,
  IdentityLockUnavailable | ReplicaGenerationInvalid
> =>
  withLock(
    locks,
    `replica:${logicalName}`,
    "exclusive",
    readGeneration(store, logicalName).pipe(
      Effect.flatMap((current) => {
        const next = (BigInt(current) + 1n).toString()
        return Effect.tryPromise({
          try: async () => {
            await store.write(logicalName, next)
            return next
          },
          catch: (cause) =>
            new ReplicaGenerationInvalid({
              logicalName,
              value: `metadata write failed: ${String(cause)}`,
            }),
        })
      }),
    ),
  )
