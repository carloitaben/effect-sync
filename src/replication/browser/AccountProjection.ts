import {
  IndexedDb,
  IndexedDbDatabase,
  type IndexedDbQueryBuilder,
  type IndexedDbTable,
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
import * as Ref from "effect/Ref"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"

/**
 * The two native schema operations the owner needs; it never inspects tables.
 * Narrower than the full native schema so tests can inject a gated build, an
 * open failure, or a newer version at these seams.
 */
export type Schema<Version extends IndexedDbVersion.AnyWithProps> = Pick<
  IndexedDbDatabase.IndexedDbSchema<never, Version>,
  "layer" | "getQueryBuilder"
>

export type ReloadReason =
  | { readonly _tag: "VersionChange"; readonly newVersion: number | null }
  /** This tab's code is older than the durable database. */
  | { readonly _tag: "VersionTooNew" }
  /** Another connection blocked this open; the native request cannot be cancelled. */
  | { readonly _tag: "Blocked" }

/** Observable lifecycle of the one lazily opened account projection connection. */
export type Session =
  | { readonly _tag: "Uninitialized" }
  | { readonly _tag: "Opening" }
  | { readonly _tag: "Open"; readonly databaseVersion: number }
  | { readonly _tag: "ReloadRequired"; readonly reason: ReloadReason }
  | { readonly _tag: "Failed"; readonly cause: unknown }
  | { readonly _tag: "Released" }

export type UnavailableSession = Exclude<
  Session,
  { readonly _tag: "Uninitialized" | "Opening" | "Open" }
>

export class SessionError extends Data.TaggedError("SessionError")<{
  readonly session: UnavailableSession
}> {
  override readonly message = `projection session unavailable: ${this.session._tag}`
}

export interface Handle<Version extends IndexedDbVersion.AnyWithProps> {
  readonly qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>
  readonly databaseVersion: number
}

/**
 * The narrow lifecycle capability a projection runtime consumes: it only warms
 * the database before taking the journal lock and observes session transitions.
 * It carries no table types, so it is version-independent by construction.
 */
export interface ProjectionSession {
  readonly sessionChanges: Stream.Stream<Session>
  /** Open the shared database if needed; the handle itself stays private. */
  readonly acquire: Effect.Effect<unknown, SessionError>
}

/**
 * Lazy owner of one account-scoped projection database. Construction and scope
 * building open nothing; the first `acquire` opens once for all concurrent
 * users. It owns no projection logic, retries, memory fallback, or refcounts.
 * Native `Effect.cached`/`RcRef` tie resource lifetime to their awaiters, so a
 * cancelled caller would release the shared database; keep the open forked in
 * the owner scope instead.
 */
export interface AccountProjection<
  Version extends IndexedDbVersion.AnyWithProps,
> extends ProjectionSession {
  readonly name: string
  readonly session: Effect.Effect<Session>
  readonly sessionChanges: Stream.Stream<Session>
  readonly acquire: Effect.Effect<Handle<Version>, SessionError>
  /** Run work, then recheck the session so a versionchange cannot look successful. */
  readonly use: <A, E, R>(
    f: (handle: Handle<Version>) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | SessionError, R>
}

/** The actual database does not declare a requested table exactly. */
export type ProjectionDatabaseMismatchReason = "missing-table" | "table-schema"

/**
 * The acquired database cannot serve the requested native version: a table is
 * absent, or it has the same name but a different schema instance. The request
 * is rejected before any typed query or transaction runs, so an incompatible
 * derived database never produces rows, progress, or writes.
 */
export class ProjectionDatabaseMismatch extends Data.TaggedError(
  "ProjectionDatabaseMismatch",
)<{
  readonly table: string
  readonly reason: ProjectionDatabaseMismatchReason
}> {
  override readonly message =
    this.reason === "missing-table"
      ? `projection database is missing table ${this.table}`
      : `projection database declares a different schema for table ${this.table}`
}

/**
 * The checked access a projection definition asks of the account database: the
 * requested native version's exact tables are compared with what the database
 * actually declares before the typed query builder is handed out.
 */
export interface ProjectionAccess<
  Version extends IndexedDbVersion.AnyWithProps,
> {
  readonly use: <A, E, R>(
    f: (handle: Handle<Version>) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | SessionError | ProjectionDatabaseMismatch, R>
}

/**
 * Honest, non-version-parameterized account database capability. Composition
 * provides one from the shared owner; every projection calls `use` with its own
 * native version and receives that version's query builder only after the
 * actual database declares the exact same table objects.
 */
export interface ProjectionDatabaseService {
  readonly session: Effect.Effect<Session>
  readonly sessionChanges: Stream.Stream<Session>
  /** Warm the lazy database; no table is requested or checked here. */
  readonly acquire: Effect.Effect<void, SessionError>
  readonly use: <Version extends IndexedDbVersion.AnyWithProps>(
    version: Version,
  ) => <A, E, R>(
    f: (handle: Handle<Version>) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | SessionError | ProjectionDatabaseMismatch, R>
}

/**
 * The single account-scoped projection database capability. `Context` holds one
 * provider per key, so composing two capability layers follows its standard
 * last-provision-wins rule. The winner is not trusted: every `use` rechecks the
 * actual tables, so an incompatible last winner fails visibly instead of
 * masquerading as a healthy owner.
 */
export class ProjectionDatabase extends Context.Service<
  ProjectionDatabase,
  ProjectionDatabaseService
>()("AccountProjection/Database") {}

/**
 * Validate the requested native version against the tables the acquired
 * database actually declares. Same-name tables must be the exact objects
 * (schema instances), not lookalikes.
 */
const tableMismatch = (
  actual: ReadonlyMap<string, IndexedDbTable.AnyWithProps>,
  requested: IndexedDbVersion.AnyWithProps,
): ProjectionDatabaseMismatch | undefined => {
  for (const [name, table] of requested.tables) {
    const declared = actual.get(name)
    if (declared === undefined)
      return new ProjectionDatabaseMismatch({
        table: name,
        reason: "missing-table",
      })
    if (declared !== table)
      return new ProjectionDatabaseMismatch({
        table: name,
        reason: "table-schema",
      })
  }
  return undefined
}

/**
 * Adapt one opened owner into the checked capability. Construction opens
 * nothing and inspects no tables; validation happens on each `use`, against the
 * handle's real table declarations. The explicit typed owner remains available
 * to low-level materializer helpers and infrastructure tests.
 */
export const makeProjectionDatabase = <
  Version extends IndexedDbVersion.AnyWithProps,
>(
  owner: AccountProjection<Version>,
): ProjectionDatabaseService => ({
  session: owner.session,
  sessionChanges: owner.sessionChanges,
  acquire: Effect.asVoid(owner.acquire),
  use:
    <Requested extends IndexedDbVersion.AnyWithProps>(version: Requested) =>
    <A, E, R>(
      f: (handle: Handle<Requested>) => Effect.Effect<A, E, R>,
    ): Effect.Effect<A, E | SessionError | ProjectionDatabaseMismatch, R> =>
      owner.use(
        (handle): Effect.Effect<A, E | ProjectionDatabaseMismatch, R> => {
          const mismatch = tableMismatch(handle.qb.tables, version)
          if (mismatch !== undefined) return Effect.fail(mismatch)
          // Every requested table was proven to be the exact object the
          // acquired database declares, so this only narrows which names the
          // typed query view exposes; runtime behavior is the same builder.
          const qb =
            handle.qb as unknown as IndexedDbQueryBuilder.IndexedDbQueryBuilder<Requested>
          return f({ qb, databaseVersion: handle.databaseVersion })
        },
      ),
})

type OpenGuard = {
  readonly tracked: Set<IDBOpenDBRequest>
  abandoned: boolean
}

const closeOnSuccess = (request: IDBOpenDBRequest) => {
  request.addEventListener("success", () => request.result.close(), {
    once: true,
  })
}

/**
 * Track native open requests only. A blocked/open-failed request cannot be
 * cancelled, so a late success must be closed if the owner already moved on.
 */
const guardedIndexedDb =
  (guard: OpenGuard) =>
  (native: IndexedDb.IndexedDb): IndexedDb.IndexedDb => {
    const open: IDBFactory["open"] = (name, version) => {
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
    }
    const factory: IDBFactory = {
      open,
      deleteDatabase: (name) => native.indexedDB.deleteDatabase(name),
      cmp: (first, second) => native.indexedDB.cmp(first, second),
      databases: () => native.indexedDB.databases?.() ?? Promise.resolve([]),
    }
    return IndexedDb.make({
      indexedDB: factory,
      IDBKeyRange: native.IDBKeyRange,
    })
  }

/**
 * Single-flight acquisition state, kept separate from the observable `current`
 * session. `state` caches the capability (the shared open deferred or handle)
 * and never becomes ReloadRequired by itself: the native versionchange listener
 * is synchronous and cannot rewrite an Effect `Ref`. Paths that hand out a
 * handle (`ready`, `use`) therefore revalidate `current` instead of trusting
 * the cached `Open`.
 */
type AcquireState<Version extends IndexedDbVersion.AnyWithProps> =
  | { readonly _tag: "Idle" }
  | {
      readonly _tag: "Opening"
      readonly deferred: Deferred.Deferred<Handle<Version>, SessionError>
    }
  | { readonly _tag: "Open"; readonly handle: Handle<Version> }
  | { readonly _tag: "Terminal"; readonly error: SessionError }

const unavailableSession = (session: Session): UnavailableSession =>
  session._tag === "Uninitialized" ||
  session._tag === "Opening" ||
  session._tag === "Open"
    ? {
        _tag: "Failed",
        cause: new Error(`session ${session._tag} cannot be used`),
      }
    : session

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
      if (error.reason === "Blocked")
        return { _tag: "ReloadRequired", reason: { _tag: "Blocked" } }
      if (
        error.reason === "OpenError" &&
        namedCause(error.cause) === "VersionError"
      )
        return { _tag: "ReloadRequired", reason: { _tag: "VersionTooNew" } }
    }
    return { _tag: "Failed", cause: error }
  }
  return { _tag: "Failed", cause: Cause.squash(cause) }
}

/** Construct the lazy owner in the caller's scope. Nothing opens until use. */
export const makeAccountProjection = <
  Version extends IndexedDbVersion.AnyWithProps,
>(options: {
  readonly database: string
  readonly schema: Schema<Version>
  /** Production uses `IndexedDb.layerWindow`; tests use the same native seam. */
  readonly indexedDb?: Layer.Layer<IndexedDb.IndexedDb>
}): Effect.Effect<AccountProjection<Version>, never, Scope.Scope> =>
  Effect.gen(function* () {
    const scope = yield* Scope.Scope
    const state = yield* Ref.make<AcquireState<Version>>({ _tag: "Idle" })
    const changes = yield* PubSub.unbounded<Session>()
    let current: Session = { _tag: "Uninitialized" }
    let released = false
    let detachVersionChange: (() => void) | undefined
    const guard: OpenGuard = {
      tracked: new Set<IDBOpenDBRequest>(),
      abandoned: false,
    }
    const publish = (session: Session) => {
      // Release is terminal: a late open/error callback can never revive it.
      if (released && session._tag !== "Released") return
      current = session
      PubSub.publishUnsafe(changes, session)
    }
    const releasedError = new SessionError({
      session: { _tag: "Released" },
    })
    const sessionError = (session: Session): SessionError =>
      session._tag === "Released"
        ? releasedError
        : new SessionError({ session: unavailableSession(session) })
    const ready = (
      handle: Handle<Version>,
    ): Effect.Effect<Handle<Version>, SessionError> =>
      released
        ? Effect.fail(releasedError)
        : current._tag === "Open"
          ? Effect.succeed(handle)
          : Effect.fail(sessionError(current))
    const abandonLate = () => {
      guard.abandoned = true
      for (const request of guard.tracked) closeOnSuccess(request)
      guard.tracked.clear()
    }
    // Release is registered at construction so disposing during the first
    // open still settles waiters even when no native resource was acquired.
    // Do not depend on finalizer ordering: a parallel owner scope can run the
    // release and connection-scope finalizers concurrently.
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
        const pending = yield* Ref.get(state)
        if (pending._tag === "Opening")
          yield* Deferred.fail(pending.deferred, releasedError)
        yield* Ref.set(state, { _tag: "Terminal", error: releasedError })
      }),
    )

    const settle = (
      exit: Exit.Exit<
        {
          readonly connection: IDBDatabase
          readonly handle: Handle<Version>
        },
        unknown
      >,
      deferred: Deferred.Deferred<Handle<Version>, SessionError>,
    ) =>
      Effect.gen(function* () {
        // A release wins over any late success/error: never revive or leak.
        if (released) {
          if (Exit.isSuccess(exit)) exit.value.connection.close()
          // Release may have observed `Open` after this success won the state
          // write, so it could not have failed the waiter itself.
          yield* Deferred.fail(deferred, releasedError)
          return
        }
        if (Exit.isFailure(exit)) {
          abandonLate()
          // Disposal interrupts the open fiber and is the single authority for
          // completing waiters with Released; do not race it with Aborted.
          if (Cause.hasInterruptsOnly(exit.cause)) return
          const session = classifyFailure(exit)
          publish(session)
          const error = new SessionError({ session })
          yield* Ref.set(state, { _tag: "Terminal", error })
          yield* Deferred.fail(deferred, error)
          return
        }
        const { connection, handle } = exit.value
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
        detachVersionChange = () =>
          connection.removeEventListener("versionchange", onVersionChange)
        yield* Ref.set(state, { _tag: "Open", handle })
        publish({ _tag: "Open", databaseVersion: handle.databaseVersion })
        // Publish can reenter a subscriber that releases the owner or starts
        // a versionchange. Revalidate before handing the handle to the winner.
        // Both paths already detached the listener and closed the connection.
        if (released || current._tag !== "Open") {
          const error = sessionError(current)
          yield* Ref.set(state, { _tag: "Terminal", error })
          yield* Deferred.fail(deferred, error)
          return
        }
        yield* Deferred.succeed(deferred, handle)
      }).pipe(Effect.uninterruptible)

    const openOnce = (
      deferred: Deferred.Deferred<Handle<Version>, SessionError>,
    ) =>
      Effect.gen(function* () {
        // Build the native factory only on the first real open; construction
        // must not touch `window`/IndexedDB.
        const native = yield* Layer.buildWithScope(
          options.indexedDb ?? IndexedDb.layerWindow,
          connectionScope,
        )
        const indexedDb = Layer.succeed(
          IndexedDb.IndexedDb,
          guardedIndexedDb(guard)(Context.get(native, IndexedDb.IndexedDb)),
        )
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
        const connection = database.database.current
        const handle: Handle<Version> = {
          qb,
          databaseVersion: connection.version,
        }
        return { connection, handle }
      }).pipe(Effect.onExit((exit) => settle(exit, deferred)))

    const acquire = Effect.suspend(
      (): Effect.Effect<Handle<Version>, SessionError> => {
        if (released) return Effect.fail(releasedError)
        return Ref.get(state).pipe(
          Effect.flatMap((acquireState) => {
            switch (acquireState._tag) {
              case "Open":
                return ready(acquireState.handle)
              case "Terminal":
                return Effect.fail(acquireState.error)
              case "Opening":
                return Deferred.await(acquireState.deferred).pipe(
                  Effect.flatMap(ready),
                )
              case "Idle":
                return Effect.gen(function* () {
                  const deferred = yield* Deferred.make<
                    Handle<Version>,
                    SessionError
                  >()
                  // State write, Opening notification, and fork are one
                  // uninterruptible region. A sessionChanges subscriber can
                  // reenter synchronously during publish; if it interrupts the
                  // winner, the fork must already have happened so unrelated
                  // callers are not stranded in Opening.
                  const won = yield* Effect.uninterruptible(
                    Effect.gen(function* () {
                      const won = yield* Ref.modify(state, (value) =>
                        value._tag === "Idle"
                          ? [
                              true as const,
                              { _tag: "Opening" as const, deferred },
                            ]
                          : [false as const, value],
                      )
                      if (!won) return false
                      publish({ _tag: "Opening" })
                      // Fork in the owner scope: cancelling waiters must not
                      // abort the shared open or poison the account. The open
                      // itself stays interruptible via its owner scope.
                      yield* Effect.forkIn(openOnce(deferred), scope)
                      return true
                    }),
                  )
                  if (!won) return yield* acquire
                  return yield* Deferred.await(deferred).pipe(
                    Effect.flatMap(ready),
                  )
                })
            }
          }),
        )
      },
    )

    return {
      name: options.database,
      session: Effect.sync(() => current),
      sessionChanges: Stream.fromPubSub(changes),
      acquire,
      use: (f) =>
        Effect.gen(function* () {
          const handle = yield* acquire
          const exit = yield* Effect.exit(f(handle))
          const observed = yield* Effect.sync(() => current)
          if (observed._tag !== "Open") return yield* sessionError(observed)
          if (Exit.isFailure(exit)) return yield* Effect.failCause(exit.cause)
          return exit.value
        }),
    }
  })
