import {
  IndexedDb,
  IndexedDbDatabase,
  type IndexedDbQueryBuilder,
  type IndexedDbVersion,
} from "@effect/platform-browser"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as PubSub from "effect/PubSub"
import type * as Reactivity from "effect/reactivity/Reactivity"
import * as Ref from "effect/Ref"
import * as Result from "effect/Result"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"

/**
 * Structural slice of an `IndexedDbSchema` used by the account owner. A
 * migration chain (`make(...).add(...)`) is assignable, so P02 caches upgrade
 * natively through the same owner.
 */
export interface ProjectionSchema<
  Version extends IndexedDbVersion.AnyWithProps,
> {
  readonly layer: (
    databaseName: string,
  ) => Layer.Layer<
    IndexedDbDatabase.IndexedDbDatabase,
    IndexedDbDatabase.IndexedDbDatabaseError,
    IndexedDb.IndexedDb
  >
  readonly getQueryBuilder: Effect.Effect<
    IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
    never,
    IndexedDbDatabase.IndexedDbDatabase
  >
}

/** Why an open projection database requires a full page reload. */
export type ReloadReason =
  | {
      /** Another tab upgraded or deleted this database out from under us. */
      readonly _tag: "VersionChange"
      readonly newVersion: number | null
    }
  /** This tab's code is older than the durable database version. */
  | { readonly _tag: "VersionTooNew" }
  /** Another connection blocked this open; the request cannot be cancelled. */
  | { readonly _tag: "Blocked" }

export type SessionFailureReason =
  | "OpenError"
  | "UpgradeError"
  | "Aborted"
  | "TransactionError"
  | "Unavailable"
  | "Quota"

/**
 * Observable lifecycle of the one account-scoped projection connection. Every
 * variant carries exactly its own diagnostics; there are no optional fields.
 */
export type ProjectionSession =
  | { readonly _tag: "Uninitialized" }
  | { readonly _tag: "Opening" }
  | { readonly _tag: "Open"; readonly databaseVersion: number }
  | { readonly _tag: "ReloadRequired"; readonly reason: ReloadReason }
  | {
      readonly _tag: "Failed"
      readonly reason: SessionFailureReason
      readonly cause: unknown
    }
  | { readonly _tag: "Released" }

/** Sessions that can never serve a query again. */
export type UnavailableSession = Exclude<
  ProjectionSession,
  { readonly _tag: "Uninitialized" | "Opening" | "Open" }
>

/**
 * Typed failure for a projection database whose shared session is not open.
 * `ReloadRequired` is the normal versionchange/stale-code/blocked outcome;
 * `Failed` is a terminal open failure; `Released` means the owning scope closed.
 */
export class ProjectionSessionError extends Data.TaggedError(
  "ProjectionSessionError",
)<{
  readonly session: UnavailableSession
}> {
  override readonly message = `projection session unavailable: ${this.session._tag}`
}

export interface ProjectionHandle<
  Version extends IndexedDbVersion.AnyWithProps,
> {
  readonly qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>
  readonly databaseVersion: number
  /**
   * The exact native reactivity registry owned by this database layer. It is
   * the same instance the query builder uses, so keyed observations and
   * invalidations share one registry.
   */
  readonly reactivity: Reactivity.Reactivity
}

/**
 * The single lazy owner of one account-scoped projection database. The first
 * `acquire` opens the native layer exactly once; resources and the write gate
 * share that attempt. Opening never runs until a persistent projection needs it.
 */
export interface ProjectionDatabase<
  Version extends IndexedDbVersion.AnyWithProps,
> {
  readonly name: string
  readonly session: Effect.Effect<ProjectionSession>
  readonly sessionChanges: Stream.Stream<ProjectionSession>
  readonly acquire: Effect.Effect<
    ProjectionHandle<Version>,
    ProjectionSessionError
  >
  /**
   * Run work against the shared connection. Fails when the session is not open
   * before or after the work, so a concurrent versionchange never returns a
   * stale success.
   */
  readonly use: <A, E, R>(
    f: (handle: ProjectionHandle<Version>) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | ProjectionSessionError, R>
}

/** Open-request tracking for late connection cleanup; no Effect internals. */
interface OpenGuard {
  readonly tracked: Set<IDBOpenDBRequest>
  abandoned: boolean
}

/** Narrow a non-serving session to the typed unavailable variant used by errors. */
export const unavailableSession = (
  session: ProjectionSession,
): UnavailableSession => {
  switch (session._tag) {
    case "ReloadRequired":
    case "Failed":
    case "Released":
      return session
    case "Uninitialized":
    case "Opening":
    case "Open":
      return {
        _tag: "Failed",
        reason: "Aborted",
        cause: new Error(`session ${session._tag} cannot be used`),
      }
  }
}

const namedCause = (cause: unknown): string | undefined => {
  if (typeof cause !== "object" || cause === null) return undefined
  const name = (cause as { readonly name?: unknown }).name
  return typeof name === "string" ? name : undefined
}

const classifyFailure = (
  exit: Exit.Exit<unknown, unknown>,
): UnavailableSession => {
  const cause = Exit.isFailure(exit) ? exit.cause : Cause.empty
  const typed = Cause.findErrorOption(cause)
  if (typed._tag === "Some") {
    const error = typed.value
    if (error instanceof IndexedDbDatabase.IndexedDbDatabaseError) {
      switch (error.reason) {
        case "Blocked":
          return { _tag: "ReloadRequired", reason: { _tag: "Blocked" } }
        case "OpenError":
          switch (namedCause(error.cause)) {
            case "VersionError":
              return {
                _tag: "ReloadRequired",
                reason: { _tag: "VersionTooNew" },
              }
            case "QuotaExceededError":
              return { _tag: "Failed", reason: "Quota", cause: error.cause }
            default:
              return { _tag: "Failed", reason: "OpenError", cause: error.cause }
          }
        case "UpgradeError":
          return { _tag: "Failed", reason: "UpgradeError", cause: error.cause }
        case "Aborted":
          return { _tag: "Failed", reason: "Aborted", cause: error.cause }
        case "TransactionError":
          return {
            _tag: "Failed",
            reason: "TransactionError",
            cause: error.cause,
          }
        default:
          return { _tag: "Failed", reason: "OpenError", cause: error.cause }
      }
    }
    return { _tag: "Failed", reason: "OpenError", cause: error }
  }
  const defect = Cause.findDefect(cause)
  if (Result.isSuccess(defect)) {
    const error = defect.success
    // `IndexedDb.layerWindow` dies when the browser exposes no IndexedDB.
    if (
      error instanceof Error &&
      error.message.includes("indexedDB is not available")
    ) {
      return { _tag: "Failed", reason: "Unavailable", cause: error }
    }
    return { _tag: "Failed", reason: "OpenError", cause: error }
  }
  return { _tag: "Failed", reason: "Aborted", cause }
}

/** Close a connection that succeeds after its owner no longer wants it. */
const closeOnSuccess = (request: IDBOpenDBRequest) => {
  request.addEventListener(
    "success",
    () => {
      request.result.close()
    },
    { once: true },
  )
}

/**
 * Wraps the public IDB factory with open-request tracking only. If the owner
 * fails or is released while a blocked/failed request is still pending, a late
 * `success` closes that connection instead of leaving an unowned connection
 * that blocks a later upgrade or delete. No private Effect internals are used.
 */
const guardedIndexedDb =
  (guard: OpenGuard) =>
  (native: IndexedDb.IndexedDb): IndexedDb.IndexedDb => {
    const factory: IDBFactory = {
      open: (name, version) => {
        const request =
          version === undefined
            ? native.indexedDB.open(name)
            : native.indexedDB.open(name, version)
        if (guard.abandoned) {
          closeOnSuccess(request)
          return request
        }
        guard.tracked.add(request)
        const release = () => {
          guard.tracked.delete(request)
        }
        request.addEventListener("success", release, { once: true })
        request.addEventListener("error", release, { once: true })
        return request
      },
      deleteDatabase: (name) => native.indexedDB.deleteDatabase(name),
      cmp: (first, second) => native.indexedDB.cmp(first, second),
      databases: () =>
        native.indexedDB.databases === undefined
          ? Promise.resolve([])
          : native.indexedDB.databases(),
    }
    return IndexedDb.make({
      indexedDB: factory,
      IDBKeyRange: native.IDBKeyRange,
    })
  }

type AcquireState<Version extends IndexedDbVersion.AnyWithProps> =
  | { readonly _tag: "Idle" }
  | {
      readonly _tag: "Opening"
      readonly deferred: Deferred.Deferred<
        ProjectionHandle<Version>,
        ProjectionSessionError
      >
    }
  | { readonly _tag: "Open"; readonly handle: ProjectionHandle<Version> }
  | { readonly _tag: "Terminal"; readonly error: ProjectionSessionError }

export const makeProjectionDatabase = <
  Version extends IndexedDbVersion.AnyWithProps,
>(options: {
  readonly database: string
  readonly schema: ProjectionSchema<Version>
  /** Test override. Production uses the browser window factory. */
  readonly indexedDb?: Layer.Layer<IndexedDb.IndexedDb>
}): Effect.Effect<ProjectionDatabase<Version>, never, Scope.Scope> =>
  Effect.gen(function* () {
    const scope = yield* Effect.scope
    const state = yield* Ref.make<AcquireState<Version>>({ _tag: "Idle" })
    const changes = yield* PubSub.unbounded<ProjectionSession>()
    let current: ProjectionSession = { _tag: "Uninitialized" }
    let released = false
    const publish = (session: ProjectionSession) => {
      // Release is terminal: a late open/error callback can never revive the
      // session after the owner scope closed.
      if (released && session._tag !== "Released") return
      current = session
      PubSub.publishUnsafe(changes, session)
    }
    const releasedError = new ProjectionSessionError({
      session: { _tag: "Released" },
    })
    let detachVersionChange: (() => void) | undefined
    const guard: OpenGuard = {
      tracked: new Set<IDBOpenDBRequest>(),
      abandoned: false,
    }
    const abandonLate = () => {
      guard.abandoned = true
      for (const request of guard.tracked) closeOnSuccess(request)
      guard.tracked.clear()
    }
    // The native layer owns the connection lifetime in a child scope. The
    // release finalizer is registered at construction, before any acquire, so
    // closing the owner while the first open is still pending is handled even
    // when no native resource was ever acquired.
    const connectionScope = yield* Scope.make()
    yield* Scope.addFinalizer(scope, Scope.close(connectionScope, Exit.void))
    yield* Scope.addFinalizer(
      scope,
      Effect.gen(function* () {
        if (released) return
        released = true
        publish({ _tag: "Released" })
        detachVersionChange?.()
        detachVersionChange = undefined
        abandonLate()
        const pendingState = yield* Ref.get(state)
        if (pendingState._tag === "Opening")
          yield* Deferred.fail(pendingState.deferred, releasedError)
        yield* Ref.set(state, { _tag: "Terminal", error: releasedError })
      }),
    )
    const indexedDb = Layer.unwrap(
      Effect.map(
        Layer.build(options.indexedDb ?? IndexedDb.layerWindow),
        (context) =>
          Layer.succeed(
            IndexedDb.IndexedDb,
            guardedIndexedDb(guard)(Context.get(context, IndexedDb.IndexedDb)),
          ),
      ),
    )

    const session: Effect.Effect<ProjectionSession> = Effect.sync(() => current)

    const settleOpen = (
      exit: Exit.Exit<
        {
          readonly database: IndexedDbDatabase.IndexedDbDatabase["Service"]
          readonly qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>
        },
        unknown
      >,
      deferred: Deferred.Deferred<
        ProjectionHandle<Version>,
        ProjectionSessionError
      >,
    ): Effect.Effect<void> =>
      Effect.gen(function* () {
        // A release wins over any late success or error: never publish/revive
        // and never leave the late connection open.
        if (released) {
          if (Exit.isSuccess(exit))
            exit.value.database.database.current?.close()
          return
        }
        if (Exit.isFailure(exit)) {
          abandonLate()
          // The owner scope closing interrupts the open attempt. The owner
          // release finalizer is the single authority that completes waiting
          // callers with Released; do not race it with an Aborted failure.
          if (Cause.hasInterruptsOnly(exit.cause)) return
          const session = classifyFailure(exit)
          publish(session)
          const error = new ProjectionSessionError({ session })
          yield* Ref.set(state, { _tag: "Terminal", error })
          yield* Deferred.fail(deferred, error)
          return
        }
        const { database, qb } = exit.value
        const connection = database.database.current
        const databaseVersion = connection.version
        const onVersionChange = (event: IDBVersionChangeEvent) => {
          publish({
            _tag: "ReloadRequired",
            reason: {
              _tag: "VersionChange",
              newVersion: event.newVersion ?? null,
            },
          })
          connection.removeEventListener("versionchange", onVersionChange)
          detachVersionChange = undefined
          connection.close()
        }
        connection.addEventListener("versionchange", onVersionChange)
        detachVersionChange = () => {
          connection.removeEventListener("versionchange", onVersionChange)
        }
        const handle: ProjectionHandle<Version> = {
          qb,
          databaseVersion,
          reactivity: database.reactivity,
        }
        yield* Ref.set(state, { _tag: "Open", handle })
        // Release can land during the state write above; the session itself
        // stays terminal `Released` and this late connection must still close.
        if (released) {
          yield* Ref.set(state, { _tag: "Terminal", error: releasedError })
          detachVersionChange?.()
          detachVersionChange = undefined
          connection.close()
          return
        }
        publish({ _tag: "Open", databaseVersion })
        yield* Deferred.succeed(deferred, handle)
      }).pipe(Effect.uninterruptible)

    const openOnce = (
      deferred: Deferred.Deferred<
        ProjectionHandle<Version>,
        ProjectionSessionError
      >,
    ) =>
      Effect.gen(function* () {
        const context = yield* Layer.buildWithScope(
          options.schema.layer(options.database).pipe(Layer.provide(indexedDb)),
          connectionScope,
        )
        const database = Context.get(
          context,
          IndexedDbDatabase.IndexedDbDatabase,
        )
        const qb = yield* options.schema.getQueryBuilder.pipe(
          Effect.provideService(IndexedDbDatabase.IndexedDbDatabase, database),
        )
        return { database, qb }
      }).pipe(Effect.onExit((exit) => settleOpen(exit, deferred)))

    const acquire: Effect.Effect<
      ProjectionHandle<Version>,
      ProjectionSessionError
    > = Effect.suspend(() => {
      if (released) return Effect.fail(releasedError)
      const attempt: Effect.Effect<
        ProjectionHandle<Version>,
        ProjectionSessionError
      > = Ref.get(state).pipe(
        Effect.flatMap((acquireState) => {
          switch (acquireState._tag) {
            case "Open":
              return current._tag === "Open"
                ? Effect.succeed(acquireState.handle)
                : Effect.fail(
                    new ProjectionSessionError({
                      session: unavailableSession(current),
                    }),
                  )
            case "Terminal":
              return Effect.fail(acquireState.error)
            case "Opening":
              return Deferred.await(acquireState.deferred).pipe(
                Effect.flatMap((handle) =>
                  released
                    ? Effect.fail(releasedError)
                    : current._tag === "Open"
                      ? Effect.succeed(handle)
                      : Effect.fail(
                          new ProjectionSessionError({
                            session: unavailableSession(current),
                          }),
                        ),
                ),
              )
            case "Idle":
              return Effect.gen(function* () {
                const deferred = yield* Deferred.make<
                  ProjectionHandle<Version>,
                  ProjectionSessionError
                >()
                const won = yield* Ref.modify(state, (value) =>
                  value._tag === "Idle"
                    ? [true as const, { _tag: "Opening" as const, deferred }]
                    : [false as const, value],
                )
                if (!won) return yield* attempt
                publish({ _tag: "Opening" })
                yield* Effect.forkIn(openOnce(deferred), scope)
                return yield* Deferred.await(deferred)
              })
          }
        }),
      )
      return attempt
    })

    const use: ProjectionDatabase<Version>["use"] = (f) =>
      Effect.gen(function* () {
        const handle = yield* acquire
        const exit = yield* Effect.exit(f(handle))
        const observed = yield* session
        if (observed._tag !== "Open")
          return yield* new ProjectionSessionError({
            session: unavailableSession(observed),
          })
        if (Exit.isFailure(exit)) return yield* Effect.failCause(exit.cause)
        return exit.value
      })

    return {
      name: options.database,
      session,
      sessionChanges: Stream.fromPubSub(changes),
      acquire,
      use,
    }
  })
