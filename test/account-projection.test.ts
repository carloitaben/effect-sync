import {
  IndexedDb,
  IndexedDbDatabase,
  IndexedDbTable,
  IndexedDbVersion,
} from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Ref from "effect/Ref"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  BookmarkProjectionTable,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import { bookmarkStoreIdFor } from "../src/bookmarks/Bookmarks.ts"
import { CharacterProjectionTable } from "../src/character/CharacterProjection.ts"
import {
  type Handle,
  type Schema as ProjectionSchema,
  type Session,
  SessionError,
  makeAccountProjection,
} from "../src/replication/AccountProjection.ts"
import {
  AccountProjectionSchema,
  AccountProjectionVersion,
  ProjectionMetaTable,
  ProjectionProgressTable,
  accountProjectionDatabase,
} from "../src/replication/AccountProjectionSchema.ts"

let counter = 0
const uniqueDatabase = (label: string) =>
  `bounded-a-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

const indexedDbLayer = (factory: IDBFactory) =>
  Layer.succeed(
    IndexedDb.IndexedDb,
    IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
  )

const fakeIndexedDb = indexedDbLayer(indexedDB)

interface TrackedFactory {
  readonly factory: IDBFactory
  readonly opens: Array<string>
  readonly deletes: Array<string>
  readonly closes: Array<string>
}

const trackedFactory = (onClose?: () => void): TrackedFactory => {
  const opens: Array<string> = []
  const deletes: Array<string> = []
  const closes: Array<string> = []
  const factory: IDBFactory = {
    open(name, version) {
      opens.push(name)
      const request =
        version === undefined
          ? indexedDB.open(name)
          : indexedDB.open(name, version)
      request.addEventListener(
        "success",
        () => {
          const database = request.result
          const close = database.close.bind(database)
          database.close = () => {
            closes.push(name)
            onClose?.()
            close()
          }
        },
        { once: true },
      )
      return request
    },
    deleteDatabase(name) {
      deletes.push(name)
      return indexedDB.deleteDatabase(name)
    },
    cmp: (first, second) => indexedDB.cmp(first, second),
    databases: () =>
      indexedDB.databases === undefined
        ? Promise.resolve([])
        : indexedDB.databases(),
  }
  return { factory, opens, deletes, closes }
}

const makeOwner = (
  database: string,
  indexedDb: Layer.Layer<IndexedDb.IndexedDb>,
  schema: ProjectionSchema<
    typeof AccountProjectionVersion
  > = AccountProjectionSchema,
) => makeAccountProjection({ database, schema, indexedDb })

const bookmarkRow = (
  namespace: string,
  characterId: string,
  createdAt = new Date(0),
): BookmarkProjectionRow => ({ namespace, characterId, createdAt })

const readRows = (
  handle: Handle<typeof AccountProjectionVersion>,
  namespace: string,
) =>
  handle.qb
    .from(BookmarkProjectionTable.tableName)
    .select("byNamespace")
    .equals(namespace)

const sessionError = (exit: Exit.Exit<unknown, unknown>): SessionError => {
  if (Exit.isSuccess(exit)) throw new Error("expected an exit failure")
  const error = Cause.findErrorOption(exit.cause)
  if (error._tag === "None") throw new Error("expected a typed session error")
  expect(error.value).toBeInstanceOf(SessionError)
  return error.value as SessionError
}

const gatedSchema = (
  started: Deferred.Deferred<void>,
  gate: Deferred.Deferred<void>,
): ProjectionSchema<typeof AccountProjectionVersion> => ({
  getQueryBuilder: AccountProjectionSchema.getQueryBuilder,
  layer: (name) =>
    Layer.unwrap(
      Effect.gen(function* () {
        yield* Deferred.succeed(started, undefined)
        yield* Deferred.await(gate)
        return AccountProjectionSchema.layer(name)
      }),
    ),
})

const higherTable = IndexedDbTable.make({
  name: "feature",
  schema: Schema.Struct({ id: Schema.String }),
  keyPath: "id",
})

/** Native version 1 as published by checkpoint A, including its unused reset fields. */
const legacyMetaTable = IndexedDbTable.make({
  name: ProjectionMetaTable.tableName,
  schema: Schema.Struct({
    namespace: Schema.String,
    schemaVersion: Schema.Int,
    revision: Schema.Int,
    resetEpoch: Schema.Int,
    resetPending: Schema.Boolean,
  }),
  keyPath: "namespace",
})

const legacyVersion = IndexedDbVersion.make(
  BookmarkProjectionTable,
  ProjectionProgressTable,
  legacyMetaTable,
)

const legacySchema = IndexedDbDatabase.make(legacyVersion, (api) =>
  Effect.gen(function* () {
    yield* api.createObjectStore(BookmarkProjectionTable.tableName)
    yield* api.createIndex(BookmarkProjectionTable.tableName, "byNamespace")
    yield* api.createObjectStore(ProjectionProgressTable.tableName)
    yield* api.createIndex(ProjectionProgressTable.tableName, "byNamespace")
    yield* api.createObjectStore(ProjectionMetaTable.tableName)
  }),
)

const higherVersion = IndexedDbVersion.make(
  BookmarkProjectionTable,
  ProjectionProgressTable,
  ProjectionMetaTable,
  CharacterProjectionTable,
  higherTable,
)

const higherSchema = AccountProjectionSchema.add(
  higherVersion,
  (_from, toApi) => toApi.createObjectStore(higherTable.tableName),
)

describe("lazy account projection owner", () => {
  it.live(
    "opens nothing until first use, shares one connection, closes once",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("lazy")
        const tracked = trackedFactory()
        const scope = yield* Scope.make()
        let builds = 0
        const indexedDb = Layer.effect(
          IndexedDb.IndexedDb,
          Effect.sync(() => {
            builds += 1
            return IndexedDb.make({
              indexedDB: tracked.factory,
              IDBKeyRange,
            })
          }),
        )
        const owner = yield* makeOwner(database, indexedDb).pipe(
          Effect.provideService(Scope.Scope, scope),
        )

        const initialSession = yield* owner.session
        expect(initialSession).toEqual({ _tag: "Uninitialized" })
        expect(tracked.opens).toEqual([])
        expect(builds).toBe(0)
        expect(owner.name).toBe(database)

        const entered = yield* Deferred.make<void>()
        const release = yield* Deferred.make<void>()
        const first = yield* owner
          .use(() =>
            Deferred.succeed(entered, undefined).pipe(
              Effect.andThen(Deferred.await(release)),
            ),
          )
          .pipe(Effect.forkScoped)
        yield* Deferred.await(entered)

        const secondVersion = yield* owner.use((handle) =>
          Effect.succeed(handle.databaseVersion),
        )
        expect(secondVersion).toBe(2)
        expect(tracked.opens).toHaveLength(1)
        expect(builds).toBe(1)
        expect((yield* owner.session)._tag).toBe("Open")

        yield* Deferred.succeed(release, undefined)
        yield* Fiber.join(first)

        yield* Effect.forEach(
          Array.from({ length: 25 }, (_, index) => index),
          () => owner.use(() => Effect.void),
          { discard: true },
        )
        expect(tracked.opens).toHaveLength(1)
        expect(builds).toBe(1)
        expect(tracked.closes).toEqual([])

        yield* Scope.close(scope, Exit.void)
        expect(tracked.closes).toHaveLength(1)
        expect((yield* owner.session)._tag).toBe("Released")
        expect(tracked.deletes).toEqual([])
      }),
  )

  it.live(
    "release rejects an in-flight use instead of returning a closed handle",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("release-use")
        const tracked = trackedFactory()
        const scope = yield* Scope.make()
        const owner = yield* makeOwner(
          database,
          indexedDbLayer(tracked.factory),
        ).pipe(Effect.provideService(Scope.Scope, scope))
        yield* owner.acquire

        const entered = yield* Deferred.make<void>()
        const release = yield* Deferred.make<void>()
        const inUse = yield* owner
          .use(() =>
            Deferred.succeed(entered, undefined).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.as("result"),
            ),
          )
          .pipe(Effect.forkScoped)
        yield* Deferred.await(entered)

        yield* Scope.close(scope, Exit.void)
        expect(tracked.closes).toHaveLength(1)
        yield* Deferred.succeed(release, undefined)

        const exit = yield* Fiber.await(inUse)
        expect(Exit.isFailure(exit)).toBe(true)
        if (Exit.isFailure(exit))
          expect(sessionError(exit).session._tag).toBe("Released")
      }),
  )

  it.live(
    "versionchange rejects an in-flight use instead of returning a stale success",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const database = uniqueDatabase("versionchange-use")
          const tracked = trackedFactory()
          const owner = yield* makeOwner(
            database,
            indexedDbLayer(tracked.factory),
          )
          yield* owner.acquire

          const entered = yield* Deferred.make<void>()
          const release = yield* Deferred.make<void>()
          const inUse = yield* owner
            .use(() =>
              Deferred.succeed(entered, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.as("result"),
              ),
            )
            .pipe(Effect.forkScoped)
          yield* Deferred.await(entered)

          yield* Layer.build(
            higherSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
          )
          expect(tracked.closes).toHaveLength(1)
          yield* Deferred.succeed(release, undefined)

          const exit = yield* Fiber.await(inUse)
          expect(Exit.isFailure(exit)).toBe(true)
          if (Exit.isFailure(exit))
            expect(sessionError(exit).session._tag).toBe("ReloadRequired")
        }),
      ),
  )

  it.live("namespaces bookmark rows, progress, and meta per resource", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const database = uniqueDatabase("namespace")
        const owner = yield* makeOwner(database, fakeIndexedDb)
        const alice = String(bookmarkStoreIdFor("alice"))
        const bob = String(bookmarkStoreIdFor("bob"))

        yield* owner.use((handle) =>
          Effect.gen(function* () {
            const table = handle.qb.from(BookmarkProjectionTable.tableName)
            yield* table.upsert(bookmarkRow(alice, "fox"))
            yield* table.upsert(bookmarkRow(bob, "wolf"))

            const aliceRows = yield* readRows(handle, alice)
            const bobRows = yield* readRows(handle, bob)
            expect(aliceRows.map((row) => row.characterId)).toEqual(["fox"])
            expect(bobRows.map((row) => row.characterId)).toEqual(["wolf"])
            expect(aliceRows[0]?.namespace).toBe(alice)

            const progress = handle.qb.from(ProjectionProgressTable.tableName)
            yield* progress.upsert({ namespace: alice, entryId: "alice-1" })
            yield* progress.upsert({ namespace: bob, entryId: "bob-1" })

            const aliceProgress = yield* progress
              .select("byNamespace")
              .equals(alice)
            const bobProgress = yield* progress
              .select("byNamespace")
              .equals(bob)
            expect(aliceProgress.map((row) => row.entryId)).toEqual(["alice-1"])
            expect(bobProgress.map((row) => row.entryId)).toEqual(["bob-1"])

            const meta = handle.qb.from(ProjectionMetaTable.tableName)
            yield* meta.upsert({
              namespace: alice,
              schemaVersion: 1,
              revision: 3,
            })
            const aliceMeta = yield* meta.select().equals(alice)
            const bobMeta = yield* meta.select().equals(bob)
            expect(aliceMeta).toEqual([
              {
                namespace: alice,
                schemaVersion: 1,
                revision: 3,
              },
            ])
            expect(bobMeta).toEqual([])
          }),
        )
      }),
    ),
  )

  it.live(
    "a v1 database upgrades additively and old reset fields decode away",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("migrate-v2")
        const alice = String(bookmarkStoreIdFor("alice"))

        yield* Effect.scoped(
          Effect.gen(function* () {
            const context = yield* Layer.build(
              legacySchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
            )
            const qb = yield* legacySchema.getQueryBuilder.pipe(
              Effect.provideService(
                IndexedDbDatabase.IndexedDbDatabase,
                Context.get(context, IndexedDbDatabase.IndexedDbDatabase),
              ),
            )
            yield* qb
              .from(BookmarkProjectionTable.tableName)
              .upsert(bookmarkRow(alice, "fox"))
            yield* qb
              .from(ProjectionProgressTable.tableName)
              .upsert({ namespace: alice, entryId: "entry-1" })
            yield* qb.from(ProjectionMetaTable.tableName).upsert({
              namespace: alice,
              schemaVersion: 1,
              revision: 4,
              resetEpoch: 0,
              resetPending: false,
            })
          }),
        )

        const owner = yield* makeOwner(database, fakeIndexedDb)
        yield* owner.use((handle) =>
          Effect.gen(function* () {
            expect(handle.databaseVersion).toBe(2)
            expect(
              (yield* readRows(handle, alice)).map((row) => row.characterId),
            ).toEqual(["fox"])
            const progress = yield* handle.qb
              .from(ProjectionProgressTable.tableName)
              .select("byNamespace")
              .equals(alice)
            expect(progress.map((row) => row.entryId)).toEqual(["entry-1"])
            // Removed control fields are not required to wipe the store: the
            // surviving v1 row decodes without them.
            const meta = yield* handle.qb
              .from(ProjectionMetaTable.tableName)
              .select()
              .equals(alice)
            expect(meta).toEqual([
              { namespace: alice, schemaVersion: 1, revision: 4 },
            ])
            // The additive v2 store exists and is queryable.
            yield* handle.qb.from(CharacterProjectionTable.tableName).upsert({
              namespace: "character:migrated",
              rowKey: "character",
              payload: {
                _tag: "character",
                presence: { _tag: "removed" },
              },
            })
            expect(
              yield* handle.qb
                .from(CharacterProjectionTable.tableName)
                .select("byNamespace")
                .equals("character:migrated"),
            ).toHaveLength(1)
          }),
        )
      }),
  )

  it.live("cancelling one waiter leaves the shared open alive", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const database = uniqueDatabase("cancel-one")
        const tracked = trackedFactory()
        const started = yield* Deferred.make<void>()
        const gate = yield* Deferred.make<void>()
        const owner = yield* makeOwner(
          database,
          indexedDbLayer(tracked.factory),
          gatedSchema(started, gate),
        )
        const first = yield* owner.acquire.pipe(Effect.forkScoped)
        yield* Deferred.await(started)
        const second = yield* owner.acquire.pipe(Effect.forkScoped)
        yield* Fiber.interrupt(first)

        yield* Deferred.succeed(gate, undefined)
        const handle = yield* Fiber.join(second)
        expect(handle.databaseVersion).toBe(2)
        expect(tracked.opens).toHaveLength(1)

        const later = yield* owner.acquire
        expect(later.qb).toBe(handle.qb)
        expect(tracked.opens).toHaveLength(1)
      }),
    ),
  )

  it.live("cancelling all waiters does not poison a later user", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const database = uniqueDatabase("cancel-all")
        const tracked = trackedFactory()
        const started = yield* Deferred.make<void>()
        const gate = yield* Deferred.make<void>()
        const owner = yield* makeOwner(
          database,
          indexedDbLayer(tracked.factory),
          gatedSchema(started, gate),
        )
        const first = yield* owner.acquire.pipe(Effect.forkScoped)
        yield* Deferred.await(started)
        const second = yield* owner.acquire.pipe(Effect.forkScoped)
        yield* Fiber.interrupt(first)
        yield* Fiber.interrupt(second)

        yield* Deferred.succeed(gate, undefined)
        const handle = yield* owner.acquire
        expect(handle.databaseVersion).toBe(2)
        expect(tracked.opens).toHaveLength(1)
      }),
    ),
  )

  it.live("reentrant Opening interrupt does not strand a later caller", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("reentrant-interrupt")
      const tracked = trackedFactory()
      const scope = yield* Scope.make()
      const owner = yield* makeOwner(
        database,
        indexedDbLayer(tracked.factory),
      ).pipe(Effect.provideService(Scope.Scope, scope))
      const target = yield* Ref.make<Fiber.Fiber<unknown, unknown> | undefined>(
        undefined,
      )
      const consumer = yield* owner.sessionChanges.pipe(
        Stream.runForEach((session) =>
          session._tag === "Opening"
            ? Effect.gen(function* () {
                const fiber = yield* Ref.get(target)
                if (fiber !== undefined) yield* Fiber.interrupt(fiber)
              })
            : Effect.void,
        ),
        Effect.forkScoped,
      )
      yield* Effect.yieldNow

      const winner = yield* owner.acquire.pipe(Effect.forkScoped)
      yield* Ref.set(target, winner)
      yield* Effect.yieldNow
      const winnerExit = yield* Fiber.await(winner)
      expect(Exit.isFailure(winnerExit)).toBe(true)

      const later = yield* owner.acquire.pipe(Effect.timeoutOption("1 second"))
      expect(Option.isSome(later)).toBe(true)
      expect(tracked.opens).toHaveLength(1)
      yield* Fiber.interrupt(consumer)
      yield* Scope.close(scope, Exit.void)
    }),
  )

  it.live(
    "closing the acquiring request scope on Opening does not strand a later caller",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("request-scope-close")
        const tracked = trackedFactory()
        const ownerScope = yield* Scope.make()
        const owner = yield* makeOwner(
          database,
          indexedDbLayer(tracked.factory),
        ).pipe(Effect.provideService(Scope.Scope, ownerScope))
        const requestScope = yield* Scope.make()
        const consumer = yield* owner.sessionChanges.pipe(
          Stream.runForEach((session) =>
            session._tag === "Opening"
              ? Scope.close(requestScope, Exit.void)
              : Effect.void,
          ),
          Effect.forkScoped,
        )
        yield* Effect.yieldNow

        const winner = yield* owner.acquire.pipe(Effect.forkIn(requestScope))
        yield* Effect.yieldNow
        const winnerExit = yield* Fiber.await(winner)
        expect(Exit.isFailure(winnerExit)).toBe(true)

        const later = yield* owner.acquire.pipe(
          Effect.timeoutOption("1 second"),
        )
        expect(Option.isSome(later)).toBe(true)
        expect(tracked.opens).toHaveLength(1)
        yield* Fiber.interrupt(consumer)
        yield* Scope.close(ownerScope, Exit.void)
      }),
  )

  it.live(
    "parallel owner close on Open fails the winner instead of returning a closed handle",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("parallel-close-open")
        const scopeRef = yield* Ref.make<Scope.Closeable | undefined>(undefined)
        const owner = yield* Effect.gen(function* () {
          const scope = yield* Scope.make("parallel")
          yield* Ref.set(scopeRef, scope)
          return yield* makeOwner(database, fakeIndexedDb).pipe(
            Effect.provideService(Scope.Scope, scope),
          )
        })
        const consumer = yield* owner.sessionChanges.pipe(
          Stream.runForEach((session) =>
            session._tag === "Open"
              ? Effect.gen(function* () {
                  const scope = yield* Ref.get(scopeRef)
                  if (scope !== undefined) yield* Scope.close(scope, Exit.void)
                })
              : Effect.void,
          ),
          Effect.forkScoped,
        )
        yield* Effect.yieldNow

        const exit = yield* owner.acquire.pipe(
          Effect.exit,
          Effect.timeoutOption("2 seconds"),
        )
        expect(Option.isSome(exit)).toBe(true)
        if (Option.isSome(exit)) {
          expect(Exit.isFailure(exit.value)).toBe(true)
          if (Exit.isFailure(exit.value))
            expect(sessionError(exit.value).session._tag).toBe("Released")
        }
        const session = yield* owner.session
        expect(session._tag).toBe("Released")
        yield* Fiber.interrupt(consumer)
      }),
  )

  it.live("dispose settles a pending open promptly and rejects later use", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("dispose-pending")
      const tracked = trackedFactory()
      const started = yield* Deferred.make<void>()
      const gate = yield* Deferred.make<void>()
      const scope = yield* Scope.make()
      const owner = yield* makeOwner(
        database,
        indexedDbLayer(tracked.factory),
        gatedSchema(started, gate),
      ).pipe(Effect.provideService(Scope.Scope, scope))
      const waiting = yield* owner.acquire.pipe(Effect.forkScoped)
      yield* Deferred.await(started)

      yield* Scope.close(scope, Exit.void)
      const settled = yield* Fiber.await(waiting).pipe(
        Effect.timeoutOption("1 second"),
      )
      expect(Option.isSome(settled)).toBe(true)

      const exit = yield* owner.acquire.pipe(Effect.exit)
      expect(Exit.isFailure(exit)).toBe(true)
      if (Exit.isFailure(exit))
        expect(sessionError(exit).session._tag).toBe("Released")
      expect(tracked.opens).toEqual([])
    }),
  )

  it.live(
    "a blocked upgrade stays terminal and its late success is closed",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("blocked")
        const lateClosed = yield* Deferred.make<void>()
        const tracked = trackedFactory(() =>
          Deferred.doneUnsafe(lateClosed, Effect.undefined),
        )

        const blockerScope = yield* Scope.make()
        yield* Layer.buildWithScope(
          AccountProjectionSchema.layer(database).pipe(
            Layer.provide(fakeIndexedDb),
          ),
          blockerScope,
        )

        const ownerScope = yield* Scope.make()
        const owner = yield* makeAccountProjection({
          database,
          schema: higherSchema,
          indexedDb: indexedDbLayer(tracked.factory),
        }).pipe(Effect.provideService(Scope.Scope, ownerScope))

        const blocked = yield* owner.acquire.pipe(Effect.exit)
        expect(Exit.isFailure(blocked)).toBe(true)
        if (Exit.isFailure(blocked))
          expect(sessionError(blocked).session).toEqual({
            _tag: "ReloadRequired",
            reason: { _tag: "Blocked" },
          })
        expect((yield* owner.session)._tag).toBe("ReloadRequired")
        expect(tracked.opens).toHaveLength(1)

        yield* Scope.close(ownerScope, Exit.void)
        yield* Scope.close(blockerScope, Exit.void)

        const closed = yield* Deferred.await(lateClosed).pipe(
          Effect.timeoutOption("1 second"),
        )
        expect(Option.isSome(closed)).toBe(true)
        expect(tracked.closes).toHaveLength(1)
        expect(tracked.deletes).toEqual([])

        const later = yield* owner.acquire.pipe(Effect.exit)
        expect(Exit.isFailure(later)).toBe(true)
        expect(tracked.opens).toHaveLength(1)
      }),
  )

  it.live("versionchange closes the connection and requires reload", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const database = uniqueDatabase("versionchange")
        const tracked = trackedFactory()
        const owner = yield* makeOwner(
          database,
          indexedDbLayer(tracked.factory),
        )
        yield* owner.acquire

        const reload = yield* Stream.runHead(
          owner.sessionChanges.pipe(
            Stream.filter(
              (
                session,
              ): session is Extract<Session, { _tag: "ReloadRequired" }> =>
                session._tag === "ReloadRequired",
            ),
          ),
        ).pipe(Effect.forkScoped)

        yield* Layer.build(
          higherSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
        )
        const seen = yield* Fiber.join(reload).pipe(
          Effect.timeoutOption("1 second"),
        )
        expect(Option.isSome(seen)).toBe(true)
        if (Option.isSome(seen) && Option.isSome(seen.value))
          expect(seen.value.value.reason).toEqual({
            _tag: "VersionChange",
            newVersion: 3,
          })
        expect(tracked.closes).toHaveLength(1)

        const exit = yield* owner.acquire.pipe(Effect.exit)
        expect(Exit.isFailure(exit)).toBe(true)
        if (Exit.isFailure(exit))
          expect(sessionError(exit).session._tag).toBe("ReloadRequired")
        expect(tracked.opens).toHaveLength(1)
      }),
    ),
  )

  it.live("a newer durable database is a visible VersionTooNew block", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("too-new")
      yield* Effect.scoped(
        Effect.asVoid(
          Layer.build(
            higherSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
          ),
        ),
      )

      const tracked = trackedFactory()
      const owner = yield* makeOwner(database, indexedDbLayer(tracked.factory))
      const exit = yield* owner.acquire.pipe(Effect.exit)
      expect(Exit.isFailure(exit)).toBe(true)
      if (Exit.isFailure(exit))
        expect(sessionError(exit).session).toEqual({
          _tag: "ReloadRequired",
          reason: { _tag: "VersionTooNew" },
        })
      expect(tracked.opens).toHaveLength(1)
      expect(tracked.deletes).toEqual([])

      const later = yield* owner.acquire.pipe(Effect.exit)
      expect(Exit.isFailure(later)).toBe(true)
      expect(tracked.opens).toHaveLength(1)
    }),
  )

  it.live("an ordinary open failure is visible and terminal", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const database = uniqueDatabase("open-error")
        const failure = new IndexedDbDatabase.IndexedDbDatabaseError({
          reason: "OpenError",
          cause: new Error("cannot open"),
        })
        const schema: ProjectionSchema<typeof AccountProjectionVersion> = {
          getQueryBuilder: AccountProjectionSchema.getQueryBuilder,
          layer: () =>
            Layer.effect(
              IndexedDbDatabase.IndexedDbDatabase,
              Effect.fail(failure),
            ),
        }
        const owner = yield* makeOwner(database, fakeIndexedDb, schema)
        const exit = yield* owner.acquire.pipe(Effect.exit)
        expect(Exit.isFailure(exit)).toBe(true)
        if (Exit.isFailure(exit))
          expect(sessionError(exit).session._tag).toBe("Failed")
        const observed = yield* owner.session
        expect(observed._tag).toBe("Failed")
      }),
    ),
  )

  it("derives a fresh account database name from the existing address helper", () => {
    expect(
      accountProjectionDatabase({
        serverUrl: "http://localhost:3000",
        userId: "alice",
      }),
    ).toBe('account:["http://localhost:3000","alice"]:account-projection')
  })
})
