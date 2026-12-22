import { RegistryProvider, useAtomValue } from "@effect/atom-react"
import { IndexedDb, IndexedDbDatabase } from "@effect/platform-browser"
import { beforeEach, describe, expect, it, vi } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { Base64, SchemaBinary } from "effect/encoding"
import { EventJournal, EventLogRemote } from "effect/eventlog"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as PubSub from "effect/PubSub"
import { Atom } from "effect/reactivity"
import { AtomRegistry } from "effect/reactivity"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { RpcClient, RpcSerialization } from "effect/rpc"
import * as Schema from "effect/Schema"
import * as Semaphore from "effect/Semaphore"
import * as Stream from "effect/Stream"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import { createElement } from "react"
import { renderToStaticMarkup } from "react-dom/server"
import {
  AppProjectionSchema,
  AppProjectionVersion,
  accountProjectionDatabase,
} from "../src/app/AppDatabase.ts"
import {
  type AccountKey,
  AccountRuntime,
  accountKey,
  accountJournalDatabase,
  makeReplicaAtoms,
  replicaAtoms,
  replicaKey,
} from "../src/app/AppRuntime.ts"
import { useReplicaState } from "../src/app/CharacterHooks.ts"
import { BookmarkProjectionTable } from "../src/bookmarks/BookmarkProjection.ts"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  bookmarkStoreIdFor,
  bookmarksJournalDatabaseFor,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import {
  type Character,
  CharacterRow,
  OutfitRow,
  storeIdFor,
} from "../src/character/Character.ts"
import * as CharacterReplica from "../src/character/CharacterReplica.ts"
import type { CharacterRuntime } from "../src/character/CharacterRuntime.ts"
import { OutfitId } from "../src/character/Outfit.ts"
import {
  type DirectoryCacheError,
  type DirectoryCacheModel,
  makeDirectoryCache,
} from "../src/directory/Cache.ts"
import { DirectoryCacheTable } from "../src/directory/Cache.ts"
import { PreferenceProjectionTable } from "../src/preferences/PreferenceProjection.ts"
import {
  preferenceStoreIdFor,
  ReadPreferences,
  WritePreference,
  preferencesJournalDatabaseFor,
  UserPreferenceAssignment,
  userPreferenceDefaults,
} from "../src/preferences/Preferences.ts"
import type { AccountProjection } from "../src/replication/browser/AccountProjection.ts"
import {
  makeAccountProjection,
  makeProjectionDatabase,
} from "../src/replication/browser/AccountProjection.ts"
import { makeJournalHintPoster } from "../src/replication/browser/JournalHints.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import { ProjectionReadError } from "../src/replication/projection/ProjectionErrors.ts"
import { ProjectionMetaTable } from "../src/replication/projection/ProjectionSchema.ts"
import {
  replicaAddressForDatabase,
  resolveReplicaAddress,
} from "../src/replication/ReplicaPlatform.ts"
import { withSchema } from "./bookmark-materializer-harness.ts"
import { check, eventually } from "./harness.ts"

const aliceFoxConfig = { userId: "alice", characterId: "fox" }
const aliceFoxDatabase = CharacterReplica.journalDatabase(aliceFoxConfig)

const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

/** Inject the native factory explicitly; never rely on `window` in Node. */
const makeTestAtoms = (platformFor: Parameters<typeof makeReplicaAtoms>[0]) =>
  makeReplicaAtoms(platformFor, { indexedDb: fakeIndexedDb })

// The account projection database is durable in fake-indexeddb across tests in
// this file; clear it so account/resource lifecycle assertions start cold.
beforeEach(async () => {
  const databases = await indexedDB.databases()
  await Promise.all(
    databases
      .filter((database) => database.name?.includes(":account-projection"))
      .map(
        (database) =>
          new Promise<void>((resolve) => {
            if (database.name === undefined) return resolve()
            const request = indexedDB.deleteDatabase(database.name)
            request.onsuccess = () => resolve()
            request.onerror = () => resolve()
            request.onblocked = () => resolve()
          }),
      ),
  )
})

const serverUrl = "http://localhost:1"
const bookmarkDate = new Date("2025-01-01T00:00:00.000Z")
const aliceAccount = { serverUrl, userId: "alice" }
const aliceFoxAddress = resolveReplicaAddress(aliceFoxDatabase, aliceAccount)
const aliceFoxOfflineKey = aliceFoxAddress.offlineKey
const aliceFoxRemoteIdKey = aliceFoxAddress.remoteIdKey
const testRemoteId = Schema.decodeUnknownSync(EventJournal.RemoteId)(
  new Uint8Array(16),
)
const encodeCharacter = Schema.encodeSync(
  SchemaBinary.toCodec(CharacterRow.payload),
)

const protocolLayer = Layer.effect(
  RpcClient.Protocol,
  RpcClient.Protocol.make(() =>
    Effect.gen(function* () {
      const serialization = yield* RpcSerialization.RpcSerialization
      return {
        send: () => Effect.void,
        supportsAck: false,
        supportsTransferables: false,
        codecFor: serialization.codecFor,
      }
    }),
  ),
).pipe(Layer.provide(RpcSerialization.layerSchemaBinary()))

/**
 * A local-only platform: journals are durable per database in this test, the
 * remote never completes, and no server is involved. Scope finalizers remain
 * the real CharacterReplica/Bridge ones.
 */
const memoryKeyValueStore = (
  beforeGet?: (
    key: string,
  ) => Effect.Effect<void, KeyValueStore.KeyValueStoreError>,
  onSet?: () => void,
) => {
  const values = new Map<string, string>()
  const service = KeyValueStore.makeStringOnly({
    get: (key) =>
      Effect.gen(function* () {
        const before = beforeGet?.(key)
        if (before !== undefined) yield* before
        return values.get(key)
      }),
    set: (key, value) =>
      Effect.sync(() => {
        values.set(key, value)
        onSet?.()
      }),
    remove: (key) => Effect.sync(() => void values.delete(key)),
    clear: Effect.sync(() => values.clear()),
    size: Effect.sync(() => values.size),
    keys: Effect.sync(() => [...values.keys()]),
  })
  return {
    layer: Layer.succeed(KeyValueStore.KeyValueStore, service),
    values,
  }
}

const localPlatform = (options?: {
  readonly failingIdentity?: boolean
  readonly failingStorage?: boolean
  readonly journalWriteGate?: Deferred.Deferred<void>
  readonly journalWriteStarted?: Deferred.Deferred<void>
  readonly entriesGate?: Deferred.Deferred<void>
  readonly entriesStarted?: Deferred.Deferred<void>
}) => {
  let persistentWrites = 0
  const persistent = memoryKeyValueStore(undefined, () => {
    persistentWrites++
  })
  const session = memoryKeyValueStore()
  let remoteStarts = 0
  let remoteStops = 0
  let protocolStarts = 0
  let protocolStops = 0
  const journalStarts: Array<string> = []
  const journalStops: Array<string> = []
  const journals = new Map<string, EventJournal.EventJournal["Service"]>()
  const nativeJournals = new Map<string, EventJournal.EventJournal["Service"]>()
  const identityLocks = new Map<string, Semaphore.Semaphore>()
  const journalWriteGate = options?.journalWriteGate
  const journalWriteStarted = options?.journalWriteStarted
  const entriesGate = options?.entriesGate
  const entriesStarted = options?.entriesStarted
  let armNextEntriesRead = false
  const gateEntries = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.suspend(() => {
      if (!armNextEntriesRead || entriesGate === undefined) return effect
      armNextEntriesRead = false
      return Effect.gen(function* () {
        if (entriesStarted !== undefined)
          yield* Deferred.succeed(entriesStarted, undefined)
        yield* Deferred.await(entriesGate)
        return yield* effect
      })
    })
  const journalCalls = new Map<string, number>()
  const journalFor = (database: string) => {
    const existing = journals.get(database)
    if (existing !== undefined) return existing
    const native = Effect.runSync(EventJournal.makeMemory)
    nativeJournals.set(database, native)
    let gateNextWrite = journalWriteGate !== undefined
    const gateWrite = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.suspend(() => {
        if (!gateNextWrite || journalWriteGate === undefined) return effect
        gateNextWrite = false
        if (journalWriteStarted !== undefined) {
          return Deferred.succeed(journalWriteStarted, undefined).pipe(
            Effect.andThen(Deferred.await(journalWriteGate)),
            Effect.andThen(effect),
          )
        }
        return Deferred.await(journalWriteGate).pipe(Effect.andThen(effect))
      })
    const created = EventJournal.EventJournal.of({
      ...native,
      write: (writeOptions) =>
        native.write({
          ...writeOptions,
          effect: (entry) => gateWrite(writeOptions.effect(entry)),
        }),
      writeMany: (writeOptions) =>
        native.writeMany({
          ...writeOptions,
          effect: (entries) => gateWrite(writeOptions.effect(entries)),
        }),
    })
    journals.set(database, created)
    return created
  }
  const platform: CharacterReplica.ReplicaPlatform = {
    resolveAddress: replicaAddressForDatabase,
    recoveryHints: Stream.empty,
    withIdentityLock: (account, effect) => {
      let lock = identityLocks.get(account)
      if (lock === undefined) {
        lock = Effect.runSync(Semaphore.make(1))
        identityLocks.set(account, lock)
      }
      return lock.withPermit(effect)
    },
    journal: (database) =>
      Layer.effect(
        EventJournal.EventJournal,
        Effect.acquireRelease(
          Effect.sync(() => {
            journalStarts.push(database)
            const created = journalFor(database)
            const call = (journalCalls.get(database) ?? 0) + 1
            journalCalls.set(database, call)
            // The replica opens the journal first; later layers are the
            // projection materializer. Gate only those structured scans so the
            // replica's own pending-count read is not conflated with them.
            return call === 1
              ? created
              : EventJournal.EventJournal.of({
                  ...created,
                  entries: gateEntries(created.entries),
                })
          }),
          () => Effect.sync(() => void journalStops.push(database)),
        ),
      ),
    remote: () =>
      Layer.effect(
        EventLogRemote.EventLogRemote,
        Effect.acquireRelease(
          Effect.sync(() => {
            remoteStarts++
          }),
          () =>
            Effect.sync(() => {
              remoteStops++
            }),
        ).pipe(Effect.andThen(Effect.never)),
      ),
    registerIdentity: () =>
      options?.failingIdentity === true
        ? Effect.die(new Error("session expired"))
        : Effect.void,
    persistent:
      options?.failingStorage === true
        ? Layer.succeed(
            KeyValueStore.KeyValueStore,
            KeyValueStore.makeStringOnly({
              get: () =>
                Effect.fail(
                  new KeyValueStore.KeyValueStoreError({
                    method: "get",
                    message: "storage denied",
                  }),
                ),
              set: () => Effect.void,
              remove: () => Effect.void,
              clear: Effect.void,
              size: Effect.succeed(0),
              keys: Effect.succeed([]),
            }),
          )
        : persistent.layer,
    session: session.layer,
  }
  const directoryJournal = (database: string) => {
    journalFor(database)
    const native = nativeJournals.get(database)
    if (native === undefined) throw new Error("journal missing")
    return Layer.succeed(EventJournal.EventJournal, native)
  }
  return {
    ...platform,
    directoryJournal,
    journalStarts,
    journalStops,
    patchCharacter: (
      userId: string,
      characterId: string,
      fields: Partial<Character>,
    ) =>
      journalFor(
        accountJournalDatabase(
          { serverUrl, userId },
          CharacterReplica.journalDatabase({ userId, characterId }),
        ),
      ).write({
        event: CharacterRow.tag,
        primaryKey: characterId,
        payload: encodeCharacter(
          CharacterRow.patch(characterId, fields).payload,
        ),
        effect: () => Effect.void,
      }),
    seedCharacter: (userId: string, characterId: string) =>
      journalFor(
        accountJournalDatabase(
          { serverUrl, userId },
          CharacterReplica.journalDatabase({ userId, characterId }),
        ),
      ).write({
        event: CharacterRow.tag,
        primaryKey: characterId,
        payload: encodeCharacter(
          CharacterRow.set({
            id: characterId,
            name: "Cached name",
            species: "fox",
            status: "active",
            isArchived: false,
          }).payload,
        ),
        effect: () => Effect.void,
      }),
    removeCharacter: (userId: string, characterId: string) =>
      journalFor(
        accountJournalDatabase(
          { serverUrl, userId },
          CharacterReplica.journalDatabase({ userId, characterId }),
        ),
      ).write({
        event: CharacterRow.tag,
        primaryKey: characterId,
        payload: encodeCharacter(CharacterRow.remove(characterId).payload),
        effect: () => Effect.void,
      }),
    journalEntryCount: (userId: string, characterId: string) =>
      Effect.suspend(() => {
        const journal = nativeJournals.get(
          accountJournalDatabase(
            { serverUrl, userId },
            CharacterReplica.journalDatabase({ userId, characterId }),
          ),
        )
        return journal === undefined
          ? Effect.succeed(0)
          : Effect.map(journal.entries, (entries) => entries.length)
      }),
    journalEntriesFor: (database: string) =>
      Effect.suspend(() => {
        const journal = nativeJournals.get(database)
        return journal === undefined ? Effect.succeed([]) : journal.entries
      }),
    acknowledgeCharacter: (userId: string, characterId: string) =>
      journalFor(
        accountJournalDatabase(
          { serverUrl, userId },
          CharacterReplica.journalDatabase({ userId, characterId }),
        ),
      )
        .withRemoteUncommited(testRemoteId, () => Effect.succeed(undefined))
        .pipe(Effect.asVoid),
    persistentValues: persistent.values,
    sessionValues: session.values,
    get persistentWrites() {
      return persistentWrites
    },
    get remoteStarts() {
      return remoteStarts
    },
    get remoteStops() {
      return remoteStops
    },
    get protocolStarts() {
      return protocolStarts
    },
    get protocolStops() {
      return protocolStops
    },
    armEntriesGate: () => {
      armNextEntriesRead = true
    },
    protocol: () =>
      Layer.merge(
        protocolLayer,
        Layer.effectDiscard(
          Effect.acquireRelease(
            Effect.sync(() => {
              protocolStarts++
            }),
            () =>
              Effect.sync(() => {
                protocolStops++
              }),
          ),
        ),
      ),
  }
}

const waitReplica = <A>(
  registry: AtomRegistry.AtomRegistry,
  atom: Atom.Atom<AsyncResult.AsyncResult<A, unknown>>,
) =>
  eventually(
    Effect.gen(function* () {
      const result = registry.get(atom)
      if (!AsyncResult.isSuccess(result)) {
        return yield* Effect.fail(new Error("replica is not ready"))
      }
      return result.value
    }),
  )

const entryCount = (
  registry: AtomRegistry.AtomRegistry,
  replica: CharacterRuntime,
) =>
  Effect.gen(function* () {
    const result = registry.get(replica.debug)
    if (!AsyncResult.isSuccess(result)) {
      return yield* Effect.fail(new Error("debug state is not ready"))
    }
    return result.value.journalEntries
  })

const patch = (
  registry: AtomRegistry.AtomRegistry,
  replica: CharacterRuntime,
  name: string,
) =>
  Effect.gen(function* () {
    registry.set(
      replica.writeCharacter,
      CharacterRow.patch(replica.config.characterId, { name }).payload,
    )
    yield* AtomRegistry.getResult(registry, replica.writeCharacter, {
      suspendOnWaiting: true,
    })
  })

const atomValue = <A, E>(
  registry: AtomRegistry.AtomRegistry,
  atom: Atom.Atom<AsyncResult.AsyncResult<A, E>>,
) => {
  const result = registry.get(atom)
  if (!AsyncResult.isSuccess(result)) {
    throw new Error("atom value is not ready")
  }
  return result.value
}

const expectTypedReadFailure = (
  result: AsyncResult.AsyncResult<unknown, unknown>,
  expected: { readonly _tag: string; readonly reason?: string },
) => {
  expect(AsyncResult.isFailure(result)).toBe(true)
  if (!AsyncResult.isFailure(result)) return
  expect(result.cause.reasons.some(Cause.isDieReason)).toBe(false)
  const error = Cause.findErrorOption(result.cause)
  expect(error._tag).toBe("Some")
  if (error._tag === "Some") {
    expect(Schema.is(ProjectionReadError)(error.value)).toBe(true)
    expect(error.value).toMatchObject(expected)
  }
  const squashed = Cause.squash(result.cause)
  expect(Schema.is(ProjectionReadError)(squashed)).toBe(true)
  expect(squashed).toMatchObject(expected)
}

const waitDestroyed = (doc: import("yjs").Doc) =>
  eventually(
    check(() => expect(doc.isDestroyed).toBe(true)),
    2000,
  )

const disposeRegistry = (registry: AtomRegistry.AtomRegistry) =>
  Effect.sync(() => registry.dispose())

/** Lose the meta row while leaving derived rows and progress for repair. */
const removeProjectionMeta = (database: string, namespace: string) =>
  Effect.scoped(
    Effect.gen(function* () {
      const context = yield* Layer.build(
        AppProjectionSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
      )
      const qb = yield* AppProjectionSchema.getQueryBuilder.pipe(
        Effect.provideService(
          IndexedDbDatabase.IndexedDbDatabase,
          Context.get(context, IndexedDbDatabase.IndexedDbDatabase),
        ),
      )
      yield* qb.from(ProjectionMetaTable.tableName).delete().equals(namespace)
    }),
  )

const cachedDirectoryRow = {
  id: "fox",
  name: "Cached name",
  species: "fox",
  status: "active" as const,
  isArchived: false,
  role: "owner" as const,
}

const seedDirectoryCache = (
  userId: string,
  overlays: ReadonlyArray<{
    readonly id: string
    readonly row: {
      readonly id: string
      readonly name: string
      readonly species: string
      readonly status: "active" | "draft" | "retired"
      readonly isArchived: boolean
    } | null
    readonly pending: boolean
    readonly awaitingCanonicalRevision: number | null
  }> = [],
): Effect.Effect<void, DirectoryCacheError, never> =>
  Effect.scoped(
    Effect.gen(function* () {
      const owner: AccountProjection<typeof AppProjectionVersion> =
        yield* makeAccountProjection({
          database: accountProjectionDatabase({ serverUrl, userId }),
          schema: AppProjectionSchema,
          indexedDb: fakeIndexedDb,
        })
      const cache = makeDirectoryCache(makeProjectionDatabase(owner), {
        userId,
      })
      const request = yield* cache.beginSnapshot
      yield* cache.commitSnapshot(request, {
        _tag: "Snapshot",
        userId,
        rows: [cachedDirectoryRow],
      })
      for (const overlay of overlays) {
        yield* cache.recordLocalProjection(
          overlay.id,
          overlay.row === null
            ? { _tag: "removed" }
            : { _tag: "base", row: overlay.row },
          overlay.pending,
        )
      }
    }),
  )

const readDirectoryCache = (
  userId: string,
): Effect.Effect<DirectoryCacheModel, DirectoryCacheError, never> =>
  Effect.scoped(
    Effect.gen(function* () {
      const owner: AccountProjection<typeof AppProjectionVersion> =
        yield* makeAccountProjection({
          database: accountProjectionDatabase({ serverUrl, userId }),
          schema: AppProjectionSchema,
          indexedDb: fakeIndexedDb,
        })
      return yield* makeDirectoryCache(makeProjectionDatabase(owner), {
        userId,
      }).load
    }),
  )

const writeRawDirectoryRow = (userId: string, value: unknown) =>
  Effect.callback<void, never>((resume) => {
    const request = indexedDB.open(
      accountProjectionDatabase({ serverUrl, userId }),
    )
    request.onerror = () => resume(Effect.die(request.error))
    request.onsuccess = () => {
      const connection = request.result
      const transaction = connection.transaction(
        DirectoryCacheTable.tableName,
        "readwrite",
      )
      transaction.objectStore(DirectoryCacheTable.tableName).put(value)
      transaction.oncomplete = () => {
        connection.close()
        resume(Effect.void)
      }
      transaction.onerror = () => {
        connection.close()
        resume(Effect.die(transaction.error))
      }
    }
  })

function ReplicaStateProbe() {
  const result = useReplicaState({
    serverUrl,
    userId: "alice",
    characterId: "fox",
  })
  return createElement("span", null, result._tag)
}

function BookmarksStateProbe() {
  const graph = replicaAtoms.bookmarks({ serverUrl, userId: "alice" })
  const result = useAtomValue(graph.query(ReadBookmarks)(undefined))
  return createElement("span", null, result._tag)
}

function PreferencesStateProbe() {
  const graph = replicaAtoms.preferences(aliceAccount)
  const result = useAtomValue(graph.query(ReadPreferences)(undefined))
  return createElement("span", null, result._tag)
}

describe("account-keyed replica atoms", () => {
  it.live("directory runtime receives the read-only journal port", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      const atoms = makeTestAtoms(() => platform)
      const registry = AtomRegistry.make()
      const runtimeAtom = atoms.accountRuntime(
        accountKey({ serverUrl, userId: "alice" }),
      )
      yield* eventually(
        check(() => {
          const result = registry.get(runtimeAtom)
          expect(AsyncResult.isSuccess(result)).toBe(true)
          if (AsyncResult.isSuccess(result)) {
            const runtime = Context.get(result.value, AccountRuntime)
            expect(runtime.platform.journal).toBe(platform.journal)
            expect(runtime.platform.directoryJournal).toBe(
              platform.directoryJournal,
            )
            expect(runtime.platform.directoryJournal).not.toBe(
              runtime.platform.journal,
            )
          }
        }),
      )
      yield* disposeRegistry(registry)
    }),
  )

  it("definition-bound surfaces keep stable graph and operation atoms", () => {
    const platform = localPlatform()
    const atoms = makeTestAtoms(() => platform)
    const account = { serverUrl, userId: "bound-user" }
    const first = atoms.bookmarks(account)
    const second = atoms.bookmarks(account)
    expect(second).toBe(first)
    expect(second.runtime).toBe(first.runtime)
    expect(second.query(ReadBookmarks)(undefined)).toBe(
      first.query(ReadBookmarks)(undefined),
    )
    expect(atoms.preferences(account)).toBe(atoms.preferences(account))
    // The bound surface only accepts operations the definition declares.
    // @ts-expect-error ReadPreferences is not a bookmark query
    first.query(ReadPreferences)
    // @ts-expect-error WritePreference is not a bookmark mutation
    first.mutation(WritePreference)
  })

  it.live(
    "bookmark query and commands are account-bound and share the account socket",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const account = { serverUrl, userId: "bookmark-user" }
        const registry = AtomRegistry.make()
        const bookmarks = atoms.bookmarks(account)
        const bookmarkAtom = bookmarks.query(ReadBookmarks)(undefined)
        const write = bookmarks.mutation(WriteBookmark)
        expect(atoms.bookmarks(account).query(ReadBookmarks)(undefined)).toBe(
          bookmarkAtom,
        )
        expect(
          atoms
            .bookmarks({ ...account, serverUrl: `${serverUrl}/other` })
            .query(ReadBookmarks)(undefined),
        ).not.toBe(bookmarkAtom)

        const unmountBookmarks = registry.mount(bookmarkAtom)
        const preferencesGraph = atoms.preferences(account)
        const preferences = preferencesGraph.query(ReadPreferences)(undefined)
        const unmountPreferences = registry.mount(preferences)
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(registry.get(bookmarkAtom))).toBe(
              true,
            ),
          ),
        )
        const bookmark: Bookmark = {
          characterId: "fox",
          createdAt: bookmarkDate,
        }
        const second = { ...bookmark, characterId: "wolf" }
        registry.set(write, BookmarkRow.set(bookmark).payload)
        registry.set(write, BookmarkRow.set(second).payload)
        yield* eventually(
          check(() => {
            const result = registry.get(bookmarkAtom)
            expect(AsyncResult.isSuccess(result)).toBe(true)
            if (AsyncResult.isSuccess(result)) {
              expect(result.value.get("fox")).toEqual(bookmark)
              expect(result.value.get("wolf")).toEqual(second)
            }
          }),
        )
        yield* eventually(
          check(() => {
            expect(platform.remoteStarts).toBe(2)
            expect(platform.protocolStarts).toBe(1)
          }),
        )
        registry.set(write, BookmarkRow.remove(bookmark.characterId).payload)
        yield* eventually(
          check(() => {
            expect(atomValue(registry, bookmarkAtom).get("fox")).toBeUndefined()
            expect(atomValue(registry, bookmarkAtom).get("wolf")).toEqual(
              second,
            )
          }),
        )
        registry.set(write, BookmarkRow.set(bookmark).payload)
        yield* eventually(
          check(() => {
            expect(atomValue(registry, bookmarkAtom).get("fox")).toEqual(
              bookmark,
            )
          }),
        )
        unmountBookmarks()
        unmountPreferences()
        yield* eventually(
          check(() => {
            expect(platform.remoteStops).toBe(2)
            expect(platform.protocolStops).toBe(1)
          }),
        )
        yield* disposeRegistry(registry)

        const switched = AtomRegistry.make()
        const otherAccount = {
          serverUrl,
          userId: "other-account",
        }
        const other = atoms.bookmarks(otherAccount).query(ReadBookmarks)(
          undefined,
        )
        const unmountOther = switched.mount(other)
        expect((yield* waitReplica(switched, other)).size).toBe(0)
        unmountOther()
        yield* disposeRegistry(switched)

        const reopened = AtomRegistry.make()
        const unmountReopened = reopened.mount(bookmarkAtom)
        expect((yield* waitReplica(reopened, bookmarkAtom)).get("fox")).toEqual(
          bookmark,
        )
        unmountReopened()
        yield* disposeRegistry(reopened)
      }),
  )

  it.live(
    "one registry binds each account's bookmarks and preferences to that account",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const alice = { serverUrl, userId: "registry-alice" }
        const bob = { serverUrl, userId: "registry-bob" }
        const aliceBookmarks = atoms.bookmarks(alice)
        const bobBookmarks = atoms.bookmarks(bob)
        const alicePreferences = atoms.preferences(alice)
        const bobPreferences = atoms.preferences(bob)
        const aliceBookmarkRows = aliceBookmarks.query(ReadBookmarks)(undefined)
        const bobBookmarkRows = bobBookmarks.query(ReadBookmarks)(undefined)
        const alicePreferenceRows =
          alicePreferences.query(ReadPreferences)(undefined)
        const bobPreferenceRows =
          bobPreferences.query(ReadPreferences)(undefined)
        const mounted: ReadonlyArray<Atom.Atom<unknown>> = [
          aliceBookmarkRows,
          bobBookmarkRows,
          alicePreferenceRows,
          bobPreferenceRows,
          aliceBookmarks.runtime,
          bobBookmarks.runtime,
          alicePreferences.runtime,
          bobPreferences.runtime,
        ]
        const unmounts = mounted.map((atom) => registry.mount(atom))
        const settled = { suspendOnWaiting: true } as const
        const aliceBookmarkContext = yield* AtomRegistry.getResult(
          registry,
          aliceBookmarks.runtime,
          settled,
        )
        const bobBookmarkContext = yield* AtomRegistry.getResult(
          registry,
          bobBookmarks.runtime,
          settled,
        )
        const alicePreferenceContext = yield* AtomRegistry.getResult(
          registry,
          alicePreferences.runtime,
          settled,
        )
        const bobPreferenceContext = yield* AtomRegistry.getResult(
          registry,
          bobPreferences.runtime,
          settled,
        )

        // The bound store id comes from the account-bound native resource; a
        // memoized layer would serve the first account's store to the second.
        const storeIdOf = (context: Context.Context<never>) =>
          String(Context.getUnsafe(context, BrowserReplica.Controls).storeId)
        expect(storeIdOf(aliceBookmarkContext)).toBe(
          String(bookmarkStoreIdFor(alice.userId)),
        )
        expect(storeIdOf(bobBookmarkContext)).toBe(
          String(bookmarkStoreIdFor(bob.userId)),
        )
        expect(storeIdOf(alicePreferenceContext)).toBe(
          String(preferenceStoreIdFor(alice.userId)),
        )
        expect(storeIdOf(bobPreferenceContext)).toBe(
          String(preferenceStoreIdFor(bob.userId)),
        )

        const bookmark = { characterId: "fox", createdAt: bookmarkDate }
        const aliceBookmarkWrite = aliceBookmarks.mutation(WriteBookmark)
        registry.set(aliceBookmarkWrite, BookmarkRow.set(bookmark).payload)
        yield* AtomRegistry.getResult(registry, aliceBookmarkWrite, {
          suspendOnWaiting: true,
        })
        yield* eventually(
          check(() =>
            expect(atomValue(registry, aliceBookmarkRows).get("fox")).toEqual(
              bookmark,
            ),
          ),
        )
        expect(atomValue(registry, bobBookmarkRows).size).toBe(0)

        const alicePreferenceWrite = alicePreferences.mutation(WritePreference)
        registry.set(
          alicePreferenceWrite,
          UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: true,
          }).payload,
        )
        yield* AtomRegistry.getResult(registry, alicePreferenceWrite, {
          suspendOnWaiting: true,
        })
        const mature = { ...userPreferenceDefaults, showMatureContent: true }
        yield* eventually(
          check(() =>
            expect(atomValue(registry, alicePreferenceRows)).toEqual(mature),
          ),
        )
        expect(atomValue(registry, bobPreferenceRows)).toEqual(
          userPreferenceDefaults,
        )

        const aliceBookmarkJournal = accountJournalDatabase(
          alice,
          bookmarksJournalDatabaseFor(alice.userId),
        )
        const bobBookmarkJournal = accountJournalDatabase(
          bob,
          bookmarksJournalDatabaseFor(bob.userId),
        )
        const alicePreferenceJournal = accountJournalDatabase(
          alice,
          preferencesJournalDatabaseFor(alice.userId),
        )
        const bobPreferenceJournal = accountJournalDatabase(
          bob,
          preferencesJournalDatabaseFor(bob.userId),
        )
        const aliceBookmarkEntries =
          yield* platform.journalEntriesFor(aliceBookmarkJournal)
        const bobBookmarkEntries =
          yield* platform.journalEntriesFor(bobBookmarkJournal)
        const alicePreferenceEntries = yield* platform.journalEntriesFor(
          alicePreferenceJournal,
        )
        const bobPreferenceEntries =
          yield* platform.journalEntriesFor(bobPreferenceJournal)
        expect(aliceBookmarkEntries).toEqual([
          expect.objectContaining({
            event: BookmarkRow.tag,
            primaryKey: "fox",
          }),
        ])
        expect(bobBookmarkEntries).toEqual([])
        expect(alicePreferenceEntries).toEqual([
          expect.objectContaining({
            event: UserPreferenceAssignment.tag,
            primaryKey: "showMatureContent",
          }),
        ])
        expect(bobPreferenceEntries).toEqual([])

        // Each write materializes only under its account's projection database
        // and store namespace.
        const bookmarkRowsIn = (account: AccountKey, userId: string) =>
          withSchema(accountProjectionDatabase(account), (qb) =>
            qb
              .from(BookmarkProjectionTable.tableName)
              .select("byNamespace")
              .equals(String(bookmarkStoreIdFor(userId))),
          )
        const preferenceRowsIn = (account: AccountKey, userId: string) =>
          withSchema(accountProjectionDatabase(account), (qb) =>
            qb
              .from(PreferenceProjectionTable.tableName)
              .select("byNamespace")
              .equals(String(preferenceStoreIdFor(userId))),
          )
        const aliceBookmarkProjection = yield* bookmarkRowsIn(
          alice,
          alice.userId,
        )
        const bobBookmarkProjection = yield* bookmarkRowsIn(bob, bob.userId)
        const alicePreferenceProjection = yield* preferenceRowsIn(
          alice,
          alice.userId,
        )
        const bobPreferenceProjection = yield* preferenceRowsIn(bob, bob.userId)
        expect(aliceBookmarkProjection.map((row) => row.characterId)).toEqual([
          "fox",
        ])
        expect(bobBookmarkProjection).toEqual([])
        expect(alicePreferenceProjection).toEqual([
          {
            namespace: String(preferenceStoreIdFor(alice.userId)),
            setting: "showMatureContent",
            value: true,
          },
        ])
        expect(bobPreferenceProjection).toEqual([])

        // A write in the second account never reaches the first account's
        // journal, store, or projection namespace.
        const bobBookmark = { characterId: "wolf", createdAt: bookmarkDate }
        const bobBookmarkWrite = bobBookmarks.mutation(WriteBookmark)
        registry.set(bobBookmarkWrite, BookmarkRow.set(bobBookmark).payload)
        yield* AtomRegistry.getResult(registry, bobBookmarkWrite, {
          suspendOnWaiting: true,
        })
        yield* eventually(
          check(() =>
            expect(atomValue(registry, bobBookmarkRows).get("wolf")).toEqual(
              bobBookmark,
            ),
          ),
        )
        expect(
          Array.from(atomValue(registry, aliceBookmarkRows).keys()),
        ).toEqual(["fox"])
        const bobPreferenceWrite = bobPreferences.mutation(WritePreference)
        registry.set(
          bobPreferenceWrite,
          UserPreferenceAssignment.set({
            setting: "blurSensitiveImages",
            value: false,
          }).payload,
        )
        yield* AtomRegistry.getResult(registry, bobPreferenceWrite, {
          suspendOnWaiting: true,
        })
        yield* eventually(
          check(() =>
            expect(atomValue(registry, bobPreferenceRows)).toEqual({
              ...userPreferenceDefaults,
              blurSensitiveImages: false,
            }),
          ),
        )
        expect(atomValue(registry, alicePreferenceRows)).toEqual(mature)
        const aliceBookmarkEntriesAfterBob =
          yield* platform.journalEntriesFor(aliceBookmarkJournal)
        const bobBookmarkEntriesAfterBob =
          yield* platform.journalEntriesFor(bobBookmarkJournal)
        const alicePreferenceEntriesAfterBob =
          yield* platform.journalEntriesFor(alicePreferenceJournal)
        const bobPreferenceEntriesAfterBob =
          yield* platform.journalEntriesFor(bobPreferenceJournal)
        expect(aliceBookmarkEntriesAfterBob).toHaveLength(1)
        expect(bobBookmarkEntriesAfterBob).toEqual([
          expect.objectContaining({ primaryKey: "wolf" }),
        ])
        expect(alicePreferenceEntriesAfterBob).toHaveLength(1)
        expect(bobPreferenceEntriesAfterBob).toEqual([
          expect.objectContaining({ primaryKey: "blurSensitiveImages" }),
        ])
        const aliceBookmarkProjectionAfterBob = yield* bookmarkRowsIn(
          alice,
          alice.userId,
        )
        const bobBookmarkProjectionAfterBob = yield* bookmarkRowsIn(
          bob,
          bob.userId,
        )
        const alicePreferenceProjectionAfterBob = yield* preferenceRowsIn(
          alice,
          alice.userId,
        )
        const bobPreferenceProjectionAfterBob = yield* preferenceRowsIn(
          bob,
          bob.userId,
        )
        expect(
          aliceBookmarkProjectionAfterBob.map((row) => row.characterId),
        ).toEqual(["fox"])
        expect(
          bobBookmarkProjectionAfterBob.map((row) => row.characterId),
        ).toEqual(["wolf"])
        expect(
          alicePreferenceProjectionAfterBob.map((row) => row.setting),
        ).toEqual(["showMatureContent"])
        expect(
          bobPreferenceProjectionAfterBob.map((row) => row.setting),
        ).toEqual(["blurSensitiveImages"])

        // One account owner/socket per account, one remote per vertical.
        yield* eventually(
          check(() => {
            expect(platform.protocolStarts).toBe(2)
            expect(platform.remoteStarts).toBe(4)
          }),
        )
        for (const unmount of unmounts) unmount()
        yield* eventually(
          check(() => {
            expect(platform.protocolStops).toBe(2)
            expect(platform.remoteStops).toBe(4)
          }),
        )
      }),
  )

  it.live("a durable cross-tab hint refreshes the mounted bookmark query", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      const atoms = makeTestAtoms(() => platform)
      const account = { serverUrl, userId: "bookmark-user" }
      const graph = atoms.bookmarks(account)
      const rows = graph.query(ReadBookmarks)(undefined)
      const registry = AtomRegistry.make()
      yield* Effect.addFinalizer(() => disposeRegistry(registry))
      registry.mount(rows)
      yield* waitReplica(registry, rows)

      const database = accountJournalDatabase(
        account,
        bookmarksJournalDatabaseFor(account.userId),
      )
      const post = yield* makeJournalHintPoster(database)
      const bookmark = {
        characterId: "from-another-tab",
        createdAt: bookmarkDate,
      }
      const payload = yield* Schema.encodeEffect(
        SchemaBinary.toCodec(BookmarkRow.payload),
      )(BookmarkRow.set(bookmark).payload)
      yield* EventJournal.EventJournal.use((journal) =>
        journal.write({
          event: BookmarkRow.tag,
          primaryKey: bookmark.characterId,
          payload,
          effect: () => Effect.void,
        }),
      ).pipe(
        // The platform interface erases journal acquisition errors.
        // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
        Effect.provide(platform.journal(database)),
        Effect.orDie,
      )
      expect(atomValue(registry, rows).size).toBe(0)
      yield* post
      yield* eventually(
        check(() =>
          expect(atomValue(registry, rows).get(bookmark.characterId)).toEqual(
            bookmark,
          ),
        ),
      )
    }),
  )

  it.live(
    "preferences propagate across mounted tabs and survive an account switch",
    () =>
      Effect.gen(function* () {
        const journalWriteGate = yield* Deferred.make<void>()
        const journalWriteStarted = yield* Deferred.make<void>()
        const platform = localPlatform({
          journalWriteGate,
          journalWriteStarted,
        })
        const atoms = makeTestAtoms(() => platform)
        const account = { serverUrl, userId: "preferences-user" }
        const registry = AtomRegistry.make()
        const peer = AtomRegistry.make()
        const anotherPeer = AtomRegistry.make()
        for (const tab of [registry, peer, anotherPeer]) {
          yield* Effect.addFinalizer(() => disposeRegistry(tab))
        }
        const graph = atoms.preferences(account)
        const values = graph.query(ReadPreferences)(undefined)
        const write = graph.mutation(WritePreference)
        expect(
          atoms.preferences(account).query(ReadPreferences)(undefined),
        ).toBe(values)
        registry.mount(write)
        for (const tab of [registry, peer, anotherPeer]) {
          tab.mount(values)
          const defaults = yield* waitReplica(tab, values)
          expect(defaults).toEqual(userPreferenceDefaults)
        }
        const assignment = UserPreferenceAssignment.set({
          setting: "showMatureContent",
          value: true,
        })
        registry.set(write, assignment.payload)
        expect(AsyncResult.isWaiting(registry.get(write))).toBe(true)
        yield* Deferred.await(journalWriteStarted)
        expect(AsyncResult.isWaiting(registry.get(write))).toBe(true)
        yield* Deferred.succeed(journalWriteGate, undefined)
        const mature = { ...userPreferenceDefaults, showMatureContent: true }
        yield* eventually(
          check(() => {
            expect(atomValue(registry, values)).toEqual(mature)
            expect(AsyncResult.isSuccess(registry.get(write))).toBe(true)
          }),
        )

        const database = accountJournalDatabase(
          account,
          preferencesJournalDatabaseFor(account.userId),
        )
        const post = yield* makeJournalHintPoster(database)
        expect(atomValue(peer, values)).toEqual(userPreferenceDefaults)
        expect(atomValue(anotherPeer, values)).toEqual(userPreferenceDefaults)
        yield* post
        yield* eventually(
          check(() => {
            expect(atomValue(peer, values)).toEqual(mature)
            expect(atomValue(anotherPeer, values)).toEqual(mature)
          }),
        )
        yield* disposeRegistry(registry)
        yield* eventually(
          check(() => {
            expect(platform.remoteStops).toBe(1)
            expect(platform.protocolStops).toBe(1)
          }),
        )

        const next = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(next))
        const otherAccount = { ...account, userId: "other-account" }
        const otherGraph = atoms.preferences(otherAccount)
        const otherValues = otherGraph.query(ReadPreferences)(undefined)
        const otherWrite = otherGraph.mutation(WritePreference)
        expect(otherValues).not.toBe(values)
        next.mount(otherValues)
        const defaults = yield* waitReplica(next, otherValues)
        expect(defaults).toEqual(userPreferenceDefaults)
        expect(AsyncResult.isInitial(next.get(otherWrite))).toBe(true)
        expect(atomValue(peer, values)).toEqual(mature)

        next.reset()
        next.mount(values)
        next.mount(write)
        const restored = yield* waitReplica(next, values)
        expect(restored).toEqual(mature)
        expect(AsyncResult.isInitial(next.get(write))).toBe(true)
        next.set(
          write,
          UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: false,
          }).payload,
        )
        yield* eventually(
          check(() => {
            expect(atomValue(next, values)).toEqual(userPreferenceDefaults)
            expect(AsyncResult.isSuccess(next.get(write))).toBe(true)
          }),
        )
      }),
  )

  it.live(
    "persistent preferences commit locally, store only explicit assignments, and add no directory pending mark",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const account = { serverUrl, userId: "preferences-persistent-user" }
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const graph = atoms.preferences(account)
        const spaceId = preferenceStoreIdFor(account.userId)
        const values = graph.query(ReadPreferences)(undefined)
        const write = graph.mutation(WritePreference)
        registry.mount(values)
        expect(yield* waitReplica(registry, values)).toEqual(
          userPreferenceDefaults,
        )

        registry.set(
          write,
          UserPreferenceAssignment.set({
            setting: "showMatureContent",
            value: true,
          }).payload,
        )
        yield* AtomRegistry.getResult(registry, write, {
          suspendOnWaiting: true,
        })
        const mature = { ...userPreferenceDefaults, showMatureContent: true }
        yield* eventually(
          check(() => expect(atomValue(registry, values)).toEqual(mature)),
        )

        const database = accountJournalDatabase(
          account,
          preferencesJournalDatabaseFor(account.userId),
        )
        const entries = yield* platform.journalEntriesFor(database)
        expect(entries).toHaveLength(1)
        expect(entries[0]).toMatchObject({
          event: UserPreferenceAssignment.tag,
          primaryKey: "showMatureContent",
        })

        // One account projection database, one explicit assignment row, and no
        // default rows for the two untouched settings.
        const projectionDatabase = accountProjectionDatabase(account)
        const rows = yield* withSchema(projectionDatabase, (qb) =>
          qb
            .from(PreferenceProjectionTable.tableName)
            .select("byNamespace")
            .equals(String(spaceId)),
        )
        expect(rows).toEqual([
          {
            namespace: String(spaceId),
            setting: "showMatureContent",
            value: true,
          },
        ])
        const databases = yield* Effect.promise(() => indexedDB.databases())
        expect(
          databases.filter((candidate) =>
            candidate.name?.includes(":account-projection"),
          ),
        ).toHaveLength(1)

        // A preference flag write never marks the active character pending.
        const cache = yield* readDirectoryCache(account.userId)
        expect(cache.overlays).toEqual([])

        const reopened = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(reopened))
        const reopenedValues = graph.query(ReadPreferences)(undefined)
        reopened.mount(reopenedValues)
        expect(yield* waitReplica(reopened, reopenedValues)).toEqual(mature)

        // Losing meta refuses the read with the original typed failure rather
        // than silently serving the defaults.
        yield* removeProjectionMeta(projectionDatabase, String(spaceId))
        const refused = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(refused))
        const refusedValues = graph.query(ReadPreferences)(undefined)
        refused.mount(refusedValues)
        yield* eventually(
          check(() =>
            expectTypedReadFailure(refused.get(refusedValues), {
              _tag: "ProjectionRepairRequired",
              reason: "materialization",
            }),
          ),
        )

        // The same mounted query recovers through the explicit rebuild, and
        // the durable preference journal is unchanged.
        const rebuild = atoms.preferencesRebuild(account)
        refused.set(rebuild, undefined)
        yield* AtomRegistry.getResult(refused, rebuild, {
          suspendOnWaiting: true,
        })
        yield* eventually(
          check(() =>
            expect(atomValue(refused, refusedValues)).toEqual(mature),
          ),
        )
        expect(yield* platform.journalEntriesFor(database)).toEqual(entries)
      }),
  )

  it.live(
    "a corrupt directory cache row is visible without blocking the local replica",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* platform.seedCharacter("alice", "fox")
        yield* seedDirectoryCache("alice")
        yield* writeRawDirectoryRow("alice", {
          key: "directory",
          snapshot: "not-an-array",
          snapshotKnown: true,
          overlays: [],
          counter: 0,
          lastAppliedSnapshotTicket: 0,
        })
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        const account = accountKey({ serverUrl, userId: "alice" })
        const rawKey = replicaKey({
          serverUrl,
          userId: "alice",
          characterId: "fox",
        })
        const directoryAtom = atoms.directory(account)
        const characterAtom = atoms.characterReplica(rawKey)
        const unmountAccount = registry.mount(atoms.accountRuntime(account))
        const unmountDirectory = registry.mount(directoryAtom)
        const unmountCharacter = registry.mount(characterAtom)

        const replica = yield* waitReplica(registry, characterAtom)
        yield* patch(registry, replica, "Local despite cache failure")
        yield* eventually(
          check(() => {
            const result = registry.get(directoryAtom)
            expect(AsyncResult.isSuccess(result)).toBe(true)
            if (AsyncResult.isSuccess(result)) {
              expect(
                Effect.runSync(SubscriptionRef.get(result.value.service.state))
                  .error,
              ).toMatchObject({ _tag: "CacheInvalid" })
            }
          }),
        )

        expect(registry.get(characterAtom)).toMatchObject({
          _tag: "Success",
          value: { doc: replica.doc },
        })
        expect(replica.doc.isDestroyed).toBe(false)
        // The seeded set plus the accepted patch: the failed derived-cache write
        // never rolls back, duplicates, or acknowledges the committed journal.
        expect(yield* platform.journalEntryCount("alice", "fox")).toBe(2)
        yield* Effect.sleep("50 millis")
        expect(yield* platform.journalEntryCount("alice", "fox")).toBe(2)
        const runtimeResult = registry.get(atoms.accountRuntime(account))
        expect(AsyncResult.isSuccess(runtimeResult)).toBe(true)
        if (AsyncResult.isSuccess(runtimeResult)) {
          expect(
            Context.get(runtimeResult.value, AccountRuntime).platform
              .directoryJournal,
          ).not.toBe(
            Context.get(runtimeResult.value, AccountRuntime).platform.journal,
          )
        }

        unmountCharacter()
        unmountDirectory()
        unmountAccount()
        yield* disposeRegistry(registry)
      }),
  )

  it.live(
    "a character write durably projects into the directory cache without a mounted directory",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* platform.seedCharacter("alice", "fox")
        yield* seedDirectoryCache("alice")
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        const account = accountKey({ serverUrl, userId: "alice" })
        const rawKey = replicaKey({
          serverUrl,
          userId: "alice",
          characterId: "fox",
        })
        const directoryAtom = atoms.directory(account)
        const characterAtom = atoms.characterReplica(rawKey)
        const unmountAccount = registry.mount(atoms.accountRuntime(account))
        const unmountCharacter = registry.mount(characterAtom)

        const replica = yield* waitReplica(registry, characterAtom)
        yield* patch(registry, replica, "Projected after navigation")
        expect(yield* entryCount(registry, replica)).toBeGreaterThan(0)

        // No directory atom has been mounted yet: the write itself must have
        // recorded the pending row durably, before a later directory visit.
        const durable = yield* readDirectoryCache("alice")
        expect(
          durable.overlays.find((overlay) => overlay.id === "fox"),
        ).toMatchObject({
          _tag: "pending",
          row: { name: "Projected after navigation" },
        })

        const unmountDirectory = registry.mount(directoryAtom)
        const directory = yield* eventually(
          Effect.gen(function* () {
            const result = registry.get(directoryAtom)
            if (!AsyncResult.isSuccess(result)) {
              return yield* Effect.fail(new Error("directory is not ready"))
            }
            return result.value
          }),
        )
        const result = yield* directory.service.query({})
        expect(result).toMatchObject([
          { id: "fox", name: "Projected after navigation" },
        ])

        unmountCharacter()
        unmountDirectory()
        unmountAccount()
        yield* disposeRegistry(registry)
      }),
  )

  it.live(
    "inactive directory reads and reloads never open character journals",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* seedDirectoryCache("alice")
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make({ defaultIdleTTL: 60_000 })
        const account = accountKey({ serverUrl, userId: "alice" })
        const directoryAtom = atoms.directory(account)
        const unmount = registry.mount(directoryAtom)
        const directory = yield* eventually(
          Effect.gen(function* () {
            const result = registry.get(directoryAtom)
            if (!AsyncResult.isSuccess(result)) {
              return yield* Effect.fail(new Error("directory is not ready"))
            }
            return result.value
          }),
        )
        expect(
          (yield* SubscriptionRef.get(
            directory.service.state,
          )).snapshotRows.map((row) => row.id),
        ).toEqual(["fox"])
        expect(
          (yield* directory.service.query({ search: "cached" })).map(
            (row) => row.id,
          ),
        ).toEqual(["fox"])
        expect(
          yield* directory.service.query({
            sort: "species",
            direction: "desc",
          }),
        ).toMatchObject([{ id: "fox" }])
        yield* directory.service.reload()
        expect(yield* directory.service.membership("fox")).toEqual({
          _tag: "Member",
          role: "owner",
        })
        expect(
          platform.journalStarts.filter((database) =>
            database.includes("character-journal"),
          ),
        ).toEqual([])
        unmount()
        yield* disposeRegistry(registry)
      }),
  )

  it.live(
    "a completed local write is visible to a later directory-only visit from the cache table",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* platform.seedCharacter("alice", "fox")
        yield* seedDirectoryCache("alice")
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make({ defaultIdleTTL: 60_000 })
        const account = accountKey({ serverUrl, userId: "alice" })
        const rawKey = replicaKey({
          serverUrl,
          userId: "alice",
          characterId: "fox",
        })
        const characterAtom = atoms.characterReplica(rawKey)
        const unmountAccount = registry.mount(atoms.accountRuntime(account))
        const unmountCharacter = registry.mount(characterAtom)
        const replica = yield* waitReplica(registry, characterAtom)
        yield* patch(registry, replica, "Offline before navigating")
        unmountCharacter()
        unmountAccount()
        yield* disposeRegistry(registry)

        const durable = yield* readDirectoryCache("alice")
        expect(
          durable.overlays.find((overlay) => overlay.id === "fox"),
        ).toMatchObject({
          _tag: "pending",
          row: { name: "Offline before navigating" },
        })

        // A directory-only activation must serve the pending row from the table
        // without touching any character journal.
        const throwingPlatform = {
          ...platform,
          journal: () =>
            Layer.effect(
              EventJournal.EventJournal,
              Effect.die(new Error("directory opened a character journal")),
            ),
          directoryJournal: () =>
            Layer.effect(
              EventJournal.EventJournal,
              Effect.die(new Error("directory opened a character journal")),
            ),
        }
        const retryAtoms = makeTestAtoms(() => throwingPlatform)
        const retryRegistry = AtomRegistry.make({ defaultIdleTTL: 60_000 })
        const directoryAtom = retryAtoms.directory(account)
        const unmount = retryRegistry.mount(directoryAtom)
        const directory = yield* eventually(
          Effect.gen(function* () {
            const result = retryRegistry.get(directoryAtom)
            if (!AsyncResult.isSuccess(result)) {
              return yield* Effect.fail(new Error("directory is not ready"))
            }
            return result.value
          }),
        )
        expect(yield* directory.service.query({})).toMatchObject([
          { id: "fox", name: "Offline before navigating" },
        ])
        unmount()
        yield* disposeRegistry(retryRegistry)
      }),
  )

  it.live("closing a character binding stops its projection workers", () => {
    let online = false
    // Capture every channel: this registry activation can own multiple directory runtimes.
    const channels: Array<{
      readonly messages: Array<unknown>
      closed: boolean
    }> = []
    class TestBroadcastChannel extends EventTarget {
      readonly messages: Array<unknown> = []
      closed = false
      constructor(_name: string) {
        super()
        channels.push(this)
      }
      postMessage(message: unknown) {
        this.messages.push(message)
      }
      close() {
        this.closed = true
      }
    }

    const documentTarget = new EventTarget()
    Object.defineProperty(documentTarget, "visibilityState", {
      get: () => "visible",
    })
    const fetchStub = vi.fn(
      async (_input: RequestInfo | URL) =>
        new Response(
          JSON.stringify({
            _tag: "Snapshot",
            userId: "alice",
            rows: [
              {
                id: "fox",
                name: "Local pending edit",
                species: "fox",
                status: "active",
                isArchived: false,
                role: "owner",
              },
            ],
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        ),
    )
    vi.stubGlobal("document", documentTarget)
    vi.stubGlobal("navigator", {
      get onLine() {
        return online
      },
    })
    vi.stubGlobal("window", new EventTarget())
    vi.stubGlobal("BroadcastChannel", TestBroadcastChannel)
    vi.stubGlobal("fetch", fetchStub)

    return Effect.gen(function* () {
      const platform = localPlatform()
      yield* platform.seedCharacter("alice", "fox")
      platform.sessionValues.set(aliceFoxOfflineKey, "1")
      yield* seedDirectoryCache("alice")
      const atoms = makeTestAtoms(() => platform)
      const registry = AtomRegistry.make({
        defaultIdleTTL: 0,
        timeoutResolution: 10,
      })
      const account = accountKey({ serverUrl, userId: "alice" })
      const rawKey = replicaKey({
        serverUrl,
        userId: "alice",
        characterId: "fox",
      })
      const directoryAtom = atoms.directory(account)
      const characterAtom = atoms.characterReplica(rawKey)
      const unmountAccount = registry.mount(atoms.accountRuntime(account))
      const unmountDirectory = registry.mount(directoryAtom)
      const unmountCharacter = registry.mount(characterAtom)
      let characterMounted = true

      const run = Effect.gen(function* () {
        const replica = yield* waitReplica(registry, characterAtom)
        const directory = yield* eventually(
          Effect.gen(function* () {
            const result = registry.get(directoryAtom)
            if (!AsyncResult.isSuccess(result)) {
              return yield* Effect.fail(new Error("directory is not ready"))
            }
            return result.value
          }),
        )
        yield* patch(registry, replica, "Local pending edit")
        expect(yield* replica.scalarCommits).toBeGreaterThan(0)
        yield* eventually(
          check(() => {
            expect(channels.length).toBeGreaterThan(0)
            expect(
              Effect.runSync(SubscriptionRef.get(directory.service.state))
                .pendingIds,
            ).toContain("fox")
          }),
        )
        yield* eventually(
          Effect.gen(function* () {
            const rows = yield* directory.service.query({})
            if (
              !rows.some(
                (row) => row.id === "fox" && row.name === "Local pending edit",
              )
            ) {
              return yield* Effect.fail(
                new Error("local projection is not visible yet"),
              )
            }
            return rows
          }),
        )
        yield* eventually(
          check(() =>
            expect(
              channels.reduce(
                (count, channel) => count + channel.messages.length,
                0,
              ),
            ).toBeGreaterThan(0),
          ),
        )

        const remoteIdKey = aliceFoxAddress.remoteIdKey
        platform.persistentValues.set(remoteIdKey, Base64.encode(testRemoteId))
        online = true
        yield* replica.connect
        yield* platform.acknowledgeCharacter("alice", "fox")
        yield* eventually(
          check(() => expect(fetchStub).toHaveBeenCalledTimes(1)),
        )
        yield* patch(registry, replica, "Still local after acknowledgement")
        yield* eventually(
          check(() =>
            expect(
              Effect.runSync(SubscriptionRef.get(directory.service.state))
                .pendingIds,
            ).toContain("fox"),
          ),
        )
        yield* eventually(
          Effect.gen(function* () {
            const rows = yield* directory.service.query({})
            if (
              !rows.some(
                (row) =>
                  row.id === "fox" &&
                  row.name === "Still local after acknowledgement",
              )
            ) {
              return yield* Effect.fail(
                new Error("latest local projection is not visible yet"),
              )
            }
            return rows
          }),
        )

        if (channels.length === 0) {
          return yield* Effect.fail(
            new Error("broadcast channel was not created"),
          )
        }
        unmountCharacter()
        characterMounted = false
        yield* waitDestroyed(replica.doc)
        yield* Effect.sleep("400 millis")
        const writesBeforeClose = platform.persistentWrites
        const messagesBeforeClose = channels.flatMap(
          (channel) => channel.messages,
        )
        expect(messagesBeforeClose.length).toBeGreaterThan(0)
        expect(AsyncResult.isSuccess(registry.get(directoryAtom))).toBe(true)
        expect(
          AsyncResult.isSuccess(registry.get(atoms.accountRuntime(account))),
        ).toBe(true)

        // A peer can still append durably. Do not mount an editor command
        // here: its graph would intentionally reactivate the editor binding.
        const peerEntry = CharacterRow.patch("fox", {
          name: "Native write after binding close",
        })
        yield* EventJournal.EventJournal.use((journal) =>
          journal.write({
            event: peerEntry.event,
            primaryKey: "fox",
            payload: encodeCharacter(peerEntry.payload),
            effect: () => Effect.void,
          }),
        ).pipe(Effect.provide(platform.journal(aliceFoxAddress.database)))
        yield* platform.acknowledgeCharacter("alice", "fox")
        // A bounded negative observation catches stale projection and deferred refresh workers.
        yield* Effect.sleep("350 millis")
        expect(platform.persistentWrites).toBe(writesBeforeClose)
        expect(channels.flatMap((channel) => channel.messages)).toHaveLength(
          messagesBeforeClose.length,
        )
        expect(fetchStub).toHaveBeenCalledTimes(1)
        expect(yield* directory.service.query({})).toMatchObject([
          { id: "fox", name: "Still local after acknowledgement" },
        ])
      })
      yield* run.pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (characterMounted) unmountCharacter()
            unmountDirectory()
            unmountAccount()
          }),
        ),
        Effect.ensuring(disposeRegistry(registry)),
      )
      expect(channels.length).toBeGreaterThan(0)
      expect(channels.every((channel) => channel.closed)).toBe(true)
    }).pipe(Effect.ensuring(Effect.sync(() => vi.unstubAllGlobals())))
  })

  it("returns Initial during SSR without accessing browser globals", () => {
    const html = renderToStaticMarkup(
      createElement(RegistryProvider, {}, createElement(ReplicaStateProbe)),
    )

    expect(html).toBe("<span>Initial</span>")
  })

  it("keeps native bookmark activation lazy during SSR", () => {
    const html = renderToStaticMarkup(
      createElement(RegistryProvider, {}, createElement(BookmarksStateProbe)),
    )
    expect(html).toBe("<span>Initial</span>")
  })

  it("keeps native preference activation lazy during SSR", () => {
    const html = renderToStaticMarkup(
      createElement(RegistryProvider, {}, createElement(PreferencesStateProbe)),
    )
    expect(html).toBe("<span>Initial</span>")
  })

  it("encodes atom keys in stable schema field order", () => {
    expect(accountKey({ serverUrl, userId: "alice" })).toBe(
      `{"serverUrl":"${serverUrl}","userId":"alice"}`,
    )
    expect(replicaKey({ serverUrl, userId: "alice", characterId: "fox" })).toBe(
      `{"serverUrl":"${serverUrl}","userId":"alice","characterId":"fox"}`,
    )
  })

  it.live(
    "a disposed account registry closes its replica but keeps the journal",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const key = {
          serverUrl,
          userId: "alice",
          characterId: "fox",
        }
        const atom = atoms.characterReplica(replicaKey(key))

        const registry = AtomRegistry.make()
        const unmount = registry.mount(atom)
        const replica = yield* waitReplica(registry, atom)
        expect(platform.persistentValues.has("eventlog-identity:alice")).toBe(
          true,
        )
        expect(platform.persistentValues.has(aliceFoxRemoteIdKey)).toBe(false)
        const before = yield* entryCount(registry, replica)
        yield* patch(registry, replica, "Durable after disposal")
        const written = yield* entryCount(registry, replica)
        expect(written).toBeGreaterThan(before)
        yield* replica.disconnect
        expect(platform.sessionValues.has(aliceFoxOfflineKey)).toBe(true)
        unmount()
        yield* disposeRegistry(registry)
        yield* waitDestroyed(replica.doc)

        // A fresh registry is a new activation. It must rebuild from the durable
        // journal rather than reuse the previous runtime's in-memory value.
        const reopened = AtomRegistry.make()
        const reopenedAtom = atoms.characterReplica(replicaKey(key))
        const reopenedReplica = yield* waitReplica(reopened, reopenedAtom)
        expect(reopenedReplica.identity.publicKey).toBe(
          replica.identity.publicKey,
        )
        expect(platform.sessionValues.has(aliceFoxOfflineKey)).toBe(true)
        expect(atomValue(reopened, reopenedReplica.sync)).toMatchObject({
          wantsOnline: false,
        })
        expect(
          yield* entryCount(reopened, reopenedReplica),
        ).toBeGreaterThanOrEqual(written)
        // The persistent character vertical replays only its Yjs document;
        // structured rows come from the cached projection, never from replay.
        const boot = atomValue(
          reopened,
          reopenedReplica.debug,
        ).recentEvents.find((event) => event.event === "boot")
        expect(boot?.summary).toContain(
          "replaying CharacterDocumentUpdated.v1 only",
        )
        expect(boot?.summary).toContain(
          "structured rows from the cached projection",
        )
        expect(boot?.summary).not.toContain("rebuilt from")
        yield* disposeRegistry(reopened)
      }),
  )

  it.live("access revocation preserves a user's manual offline choice", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      const key = aliceFoxOfflineKey
      platform.sessionValues.set(key, "1")
      const atoms = makeTestAtoms(() => platform)
      const registry = AtomRegistry.make()
      const atom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
      )
      const replica = yield* waitReplica(registry, atom)
      yield* replica.setAccessAllowed(false)
      yield* replica.setAccessAllowed(true)
      expect(platform.sessionValues.get(key)).toBe("1")
      expect(platform.remoteStarts).toBe(0)
      expect(atomValue(registry, replica.sync)).toMatchObject({
        wantsOnline: false,
      })

      yield* replica.connect
      yield* eventually(check(() => expect(platform.remoteStarts).toBe(1)))
      expect(platform.sessionValues.has(key)).toBe(false)
      yield* disposeRegistry(registry)
    }),
  )

  it.live("character journals are isolated by account", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      yield* platform.seedCharacter("alice", "fox")
      yield* platform.seedCharacter("bob", "fox")
      const atoms = makeTestAtoms(() => platform)
      const registry = AtomRegistry.make()
      const aliceAtom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
      )
      const bobAtom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "bob", characterId: "fox" }),
      )
      const unmountAlice = registry.mount(aliceAtom)
      const unmountBob = registry.mount(bobAtom)

      try {
        const [aliceReplica, bobReplica] = yield* Effect.all([
          waitReplica(registry, aliceAtom),
          waitReplica(registry, bobAtom),
        ])
        yield* patch(registry, aliceReplica, "Alice private edit")

        const aliceCharacter = yield* AtomRegistry.getResult(
          registry,
          aliceReplica.character,
        )
        const bobCharacter = yield* AtomRegistry.getResult(
          registry,
          bobReplica.character,
        )
        expect(Option.isSome(aliceCharacter) && aliceCharacter.value.name).toBe(
          "Alice private edit",
        )
        expect(Option.isSome(bobCharacter) && bobCharacter.value.name).toBe(
          "Cached name",
        )
      } finally {
        unmountAlice()
        unmountBob()
        yield* disposeRegistry(registry)
      }
    }),
  )

  it.live(
    "keeps Character queries and commands bound to the same resource graph",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const hints = yield* PubSub.unbounded<void>()
        platform.persistentValues.set(
          aliceFoxRemoteIdKey,
          Base64.encode(testRemoteId),
        )
        const atoms = makeTestAtoms(() => ({
          ...platform,
          recoveryHints: Stream.fromPubSub(hints),
        }))
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const foxKey = replicaKey({ ...aliceAccount, characterId: "fox" })
        const wolfKey = replicaKey({ ...aliceAccount, characterId: "wolf" })
        const foxAtom = atoms.characterReplica(foxKey)
        const wolfAtom = atoms.characterReplica(wolfKey)
        registry.mount(foxAtom)
        registry.mount(wolfAtom)
        const fox = yield* AtomRegistry.getResult(registry, foxAtom)
        const wolf = yield* AtomRegistry.getResult(registry, wolfAtom)
        const id = yield* Schema.decodeEffect(OutfitId)("cape")
        const outfit = { characterId: "fox", id, name: "Cape" }
        const selected = fox.outfit(id)
        expect(fox.outfit(id)).toBe(selected)
        const views: ReadonlyArray<Atom.Atom<unknown>> = [
          fox.character,
          fox.characterInitialized,
          fox.outfits,
          selected,
          wolf.outfit(id),
        ]
        for (const atom of views) {
          registry.mount(atom)
        }
        expect(fox.storeId).toBe(storeIdFor("fox"))
        expect(wolf.storeId).toBe(storeIdFor("wolf"))
        expect(fox.doc).not.toBe(wolf.doc)
        expect(fox.identity.publicKey).toBe(wolf.identity.publicKey)
        expect(
          platform.persistentValues.has(
            CharacterReplica.identityStorageKey("alice"),
          ),
        ).toBe(true)
        const initialized = yield* AtomRegistry.getResult(
          registry,
          fox.characterInitialized,
        )
        const initialOutfit = yield* AtomRegistry.getResult(registry, selected)
        const initialCommits = yield* fox.scalarCommits
        expect(initialized).toBe(false)
        expect(initialOutfit).toBeUndefined()
        expect(initialCommits).toBe(0)

        registry.set(
          fox.writeCharacter,
          CharacterRow.set({
            id: "fox",
            name: "Fox",
            species: "fox",
            status: "draft",
            isArchived: false,
          }).payload,
        )
        yield* AtomRegistry.getResult(registry, fox.writeCharacter, {
          suspendOnWaiting: true,
        })
        registry.set(fox.writeOutfit, OutfitRow.set(outfit).payload)
        yield* AtomRegistry.getResult(registry, fox.writeOutfit, {
          suspendOnWaiting: true,
        })
        yield* eventually(
          check(() => {
            expect(atomValue(registry, fox.character)).toMatchObject({
              _tag: "Some",
              value: { name: "Fox" },
            })
            expect(atomValue(registry, fox.characterInitialized)).toBe(true)
            expect(
              atomValue(registry, fox.outfits).get(OutfitRow.keyOf(outfit)),
            ).toEqual(outfit)
            expect(atomValue(registry, selected)).toEqual(outfit)
          }),
        )
        const foxCommits = yield* fox.scalarCommits
        const wolfOutfit = yield* AtomRegistry.getResult(
          registry,
          wolf.outfit(id),
        )
        const wolfCommits = yield* wolf.scalarCommits
        expect(foxCommits).toBe(1)
        expect(wolfOutfit).toBeUndefined()
        expect(wolfCommits).toBe(0)

        registry.set(
          fox.writeCharacter,
          CharacterRow.patch("fox", { species: "arctic fox" }).payload,
        )
        registry.set(
          fox.writeCharacter,
          CharacterRow.patch("fox", { status: "active" }).payload,
        )
        yield* eventually(
          Effect.gen(function* () {
            const commits = yield* fox.scalarCommits
            yield* check(() => {
              expect(commits).toBe(3)
              expect(atomValue(registry, fox.character)).toMatchObject({
                _tag: "Some",
                value: { species: "arctic fox", status: "active" },
              })
            })
          }),
        )

        const peerEdit = OutfitRow.patch(
          { characterId: "fox", id },
          { name: "Peer cape" },
        )
        const payload = yield* Schema.encodeEffect(
          SchemaBinary.toCodec(OutfitRow.payload),
        )(peerEdit.payload)
        yield* EventJournal.EventJournal.use((journal) =>
          journal.write({
            event: peerEdit.event,
            primaryKey: OutfitRow.keyOf({ characterId: "fox", id }),
            payload,
            effect: () => Effect.void,
          }),
        ).pipe(Effect.provide(platform.journal(aliceFoxAddress.database)))
        yield* PubSub.publish(hints, undefined)
        yield* eventually(
          check(() => {
            expect(atomValue(registry, selected)?.name).toBe("Peer cape")
            expect(
              atomValue(registry, fox.outfits).get(OutfitRow.keyOf(outfit))
                ?.name,
            ).toBe("Peer cape")
          }),
        )

        registry.set(
          fox.writeOutfit,
          OutfitRow.remove({ characterId: "fox", id }).payload,
        )
        yield* AtomRegistry.getResult(registry, fox.writeOutfit, {
          suspendOnWaiting: true,
        })
        yield* eventually(
          check(() => {
            expect(atomValue(registry, selected)).toBeUndefined()
            expect(atomValue(registry, fox.outfits).size).toBe(0)
            expect(platform.protocolStarts).toBe(1)
          }),
        )
        const foxEntries = yield* entryCount(registry, fox)
        const wolfEntries = yield* entryCount(registry, wolf)
        expect(foxEntries).toBe(6)
        expect(wolfEntries).toBe(0)
        const sync = yield* AtomRegistry.getResult(registry, fox.sync)
        expect(sync.pending).toBe(6)
      }),
  )

  it.live(
    "mounted graph atoms keep canonical account and resource lookups alive across GC",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const rawKey = replicaKey({ ...aliceAccount, characterId: "fox" })

        function mountAccountGraphs() {
          const preferencesGraph = atoms.preferences(aliceAccount)
          const preferences = preferencesGraph.query(ReadPreferences)(undefined)
          const preferenceWrite = preferencesGraph.mutation(WritePreference)
          const bookmarksGraph = atoms.bookmarks(aliceAccount)
          const bookmarks = bookmarksGraph.query(ReadBookmarks)(undefined)
          const bookmarkWrite = bookmarksGraph.mutation(WriteBookmark)
          registry.mount(preferences)
          registry.mount(preferenceWrite)
          registry.mount(bookmarks)
          registry.mount(bookmarkWrite)
          return {
            values: preferences,
            rows: bookmarks,
          }
        }
        const { values, rows } = mountAccountGraphs()
        const {
          character: query,
          writeCharacter: command,
          doc,
        } = yield* AtomRegistry.getResult(
          registry,
          atoms.characterReplica(rawKey),
        )
        registry.mount(command)
        registry.mount(query)
        yield* AtomRegistry.getResult(registry, values)
        yield* AtomRegistry.getResult(registry, rows)
        yield* AtomRegistry.getResult(registry, query)
        if (typeof globalThis.gc === "function") {
          for (let turn = 0; turn < 5; turn++) {
            yield* Effect.promise(
              () => new Promise<void>((resume) => setImmediate(resume)),
            )
            globalThis.gc()
          }
        }
        const next = mountAccountGraphs()
        expect(next.values).toBe(values)
        expect(next.rows).toBe(rows)
        const same = yield* AtomRegistry.getResult(
          registry,
          atoms.characterReplica(rawKey),
        )
        expect(same.doc).toBe(doc)
        expect(same.character).toBe(query)
        expect(same.writeCharacter).toBe(command)
        // The character replica, its projection materializer, and the
        // bookmark/preference replicas plus their materializers share three
        // physical journal databases (preferences, bookmarks, character); the
        // projection materializers add one lazy start each on those databases.
        expect(platform.journalStarts).toHaveLength(6)
        expect(new Set(platform.journalStarts).size).toBe(3)
        yield* eventually(check(() => expect(platform.protocolStarts).toBe(1)))
        yield* disposeRegistry(registry)
        yield* waitDestroyed(doc)
        yield* eventually(
          check(() => {
            expect(platform.journalStops).toHaveLength(6)
            expect(platform.protocolStops).toBe(1)
          }),
        )
      }),
  )

  it.live(
    "hydrates an empty replica from a durable pending directory overlay without replaying it twice",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* seedDirectoryCache("bob", [
          {
            id: "fox",
            row: {
              id: "fox",
              name: "Pending offline value",
              species: "fox",
              status: "active",
              isArchived: false,
            },
            pending: true,
            awaitingCanonicalRevision: null,
          },
        ])
        // The persisted overlay is already available; do not reconcile it with
        // the (deliberately empty) journal while checking trusted bootstrap.
        const readStarted = yield* Deferred.make<void>()
        const atoms = makeTestAtoms(() => ({
          ...platform,
          directoryJournal: () =>
            Layer.effect(
              EventJournal.EventJournal,
              Deferred.succeed(readStarted, undefined).pipe(
                Effect.andThen(Effect.never),
              ),
            ),
        }))
        const registry = AtomRegistry.make()
        const account = { serverUrl, userId: "bob" }
        const characterAtom = atoms.characterReplica(
          replicaKey({ ...account, characterId: "fox" }),
        )
        const unmount = registry.mount(characterAtom)

        try {
          const replica = yield* waitReplica(registry, characterAtom)
          yield* eventually(
            check(() =>
              expect(registry.get(characterAtom)).toMatchObject({
                _tag: "Success",
              }),
            ),
          )
          const character = yield* eventually(
            Effect.gen(function* () {
              const value = yield* AtomRegistry.getResult(
                registry,
                replica.character,
              )
              if (Option.isNone(value)) {
                return yield* Effect.fail(
                  new Error("pending directory overlay was not hydrated"),
                )
              }
              return value.value
            }),
          )
          expect(character.name).toBe("Pending offline value")
          yield* Deferred.await(readStarted)
          const initialized = yield* AtomRegistry.getResult(
            registry,
            replica.characterInitialized,
          )
          const entries = yield* entryCount(registry, replica)
          expect(initialized).toBe(true)
          expect(entries).toBe(0)
          const durableCache = yield* readDirectoryCache("bob")
          expect(
            durableCache.overlays.find((overlay) => overlay.id === "fox"),
          ).toMatchObject({
            _tag: "pending",
            row: { name: "Pending offline value" },
          })
        } finally {
          unmount()
          yield* disposeRegistry(registry)
        }
      }),
  )

  it.live(
    "authority updates gate the same character activation without changing offline intent",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const offlineKey = aliceFoxOfflineKey
        platform.sessionValues.set(offlineKey, "1")
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make({ defaultIdleTTL: 60_000 })
        const rawKey = replicaKey({
          serverUrl,
          userId: "alice",
          characterId: "fox",
        })
        const atom = atoms.characterReplica(rawKey)
        const replica = yield* waitReplica(registry, atom)
        const doc = replica.doc
        const directoryAtom = atoms.directory(
          accountKey({ serverUrl, userId: "alice" }),
        )
        registry.mount(directoryAtom)
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(registry.get(directoryAtom))).toBe(
              true,
            ),
          ),
        )
        const authority = atoms.editorAuthority(rawKey)

        registry.set(
          authority,
          Option.some({
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
            sessionExpired: false,
          }),
        )
        yield* eventually(
          check(() => {
            expect(registry.get(atom)).toMatchObject({
              _tag: "Success",
              value: { doc },
            })
          }),
        )
        yield* replica.setAccessAllowed(false)
        registry.set(
          authority,
          Option.some({
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
            sessionExpired: true,
          }),
        )
        registry.set(
          authority,
          Option.some({
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
            sessionExpired: false,
          }),
        )
        yield* eventually(
          check(() => expect(platform.sessionValues.get(offlineKey)).toBe("1")),
        )
        expect(registry.get(atom)).toMatchObject({
          _tag: "Success",
          value: { doc },
        })
        expect(platform.remoteStarts).toBe(0)
        yield* disposeRegistry(registry)
        yield* waitDestroyed(doc)
      }),
  )

  it.live(
    "access revoke stops remote work and regrant honors online intent",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        const atom = atoms.characterReplica(
          replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
        )
        const replica = yield* waitReplica(registry, atom)
        yield* eventually(check(() => expect(platform.remoteStarts).toBe(1)))

        yield* replica.setAccessAllowed(false)
        yield* eventually(check(() => expect(platform.remoteStops).toBe(1)))
        expect(platform.sessionValues.has(aliceFoxOfflineKey)).toBe(false)
        expect(atomValue(registry, replica.sync)).toMatchObject({
          wantsOnline: true,
          connection: "disconnected",
        })

        yield* replica.setAccessAllowed(true)
        yield* eventually(check(() => expect(platform.remoteStarts).toBe(2)))
        yield* disposeRegistry(registry)
      }),
  )

  it.live(
    "manual connect while access is blocked records intent without connecting",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const key = aliceFoxOfflineKey
        platform.sessionValues.set(key, "1")
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        const atom = atoms.characterReplica(
          replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
        )
        const replica = yield* waitReplica(registry, atom)

        yield* replica.setAccessAllowed(false)
        yield* replica.connect
        expect(platform.sessionValues.has(key)).toBe(false)
        expect(platform.remoteStarts).toBe(0)
        expect(atomValue(registry, replica.sync)).toMatchObject({
          wantsOnline: true,
        })

        yield* replica.setAccessAllowed(true)
        yield* eventually(check(() => expect(platform.remoteStarts).toBe(1)))
        yield* disposeRegistry(registry)
      }),
  )

  it.live("a fresh account registry never observes another account", () =>
    Effect.gen(function* () {
      const alicePlatform = localPlatform()
      const bobPlatform = localPlatform()
      const atoms = makeTestAtoms((account: AccountKey) =>
        account.userId === "alice" ? alicePlatform : bobPlatform,
      )
      const aliceRegistry = AtomRegistry.make()
      const bobRegistry = AtomRegistry.make()
      const aliceAtom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
      )
      const bobAtom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "bob", characterId: "fox" }),
      )

      const alice = yield* waitReplica(aliceRegistry, aliceAtom)
      yield* patch(aliceRegistry, alice, "Alice only")
      expect(yield* entryCount(aliceRegistry, alice)).toBeGreaterThan(0)

      const bob = yield* waitReplica(bobRegistry, bobAtom)
      expect(bob).not.toBe(alice)
      expect(bob.config.userId).toBe("bob")
      expect(yield* entryCount(bobRegistry, bob)).toBe(0)

      // The old account's replica cannot become the new account's value or
      // receive the new account's edits.
      yield* patch(aliceRegistry, alice, "Still Alice")
      expect(yield* entryCount(aliceRegistry, alice)).toBeGreaterThan(1)
      expect(yield* entryCount(bobRegistry, bob)).toBe(0)

      yield* disposeRegistry(aliceRegistry)
      yield* disposeRegistry(bobRegistry)
    }),
  )

  it.live("hydrates an empty replica from the trusted directory snapshot", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      yield* seedDirectoryCache("bob")
      const atoms = makeTestAtoms(() => platform)
      const registry = AtomRegistry.make()
      const atom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "bob", characterId: "fox" }),
      )
      const unmount = registry.mount(atom)

      try {
        const replica = yield* waitReplica(registry, atom)
        const character = yield* eventually(
          Effect.gen(function* () {
            const value = yield* AtomRegistry.getResult(
              registry,
              replica.character,
            )
            if (Option.isNone(value)) {
              return yield* Effect.fail(
                new Error("trusted directory snapshot was not hydrated"),
              )
            }
            return value.value
          }),
        )
        expect(character.name).toBe("Cached name")
        expect(yield* entryCount(registry, replica)).toBe(0)
      } finally {
        unmount()
        yield* disposeRegistry(registry)
      }
    }),
  )

  it.live(
    "does not resurrect a journaled character removal from stale directory cache",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* platform.removeCharacter("bob", "fox")
        yield* seedDirectoryCache("bob", [
          {
            id: "fox",
            row: null,
            pending: false,
            awaitingCanonicalRevision: null,
          },
        ])
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        const atom = atoms.characterReplica(
          replicaKey({ serverUrl, userId: "bob", characterId: "fox" }),
        )
        const unmount = registry.mount(atom)

        try {
          const replica = yield* waitReplica(registry, atom)
          yield* eventually(
            Effect.gen(function* () {
              const character = yield* AtomRegistry.getResult(
                registry,
                replica.character,
              )
              if (Option.isSome(character)) {
                return yield* Effect.fail(
                  new Error("journaled removal was resurrected from cache"),
                )
              }
            }),
          )
          expect(yield* entryCount(registry, replica)).toBe(1)
        } finally {
          unmount()
          yield* disposeRegistry(registry)
        }
      }),
  )

  it.live(
    "keeps a patch-only journal edit over the trusted directory seed across reload",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* seedDirectoryCache("bob")
        yield* platform.patchCharacter("bob", "fox", { name: "Patched only" })
        const atoms = makeTestAtoms(() => platform)
        const key = replicaKey({ serverUrl, userId: "bob", characterId: "fox" })
        const open = () =>
          Effect.gen(function* () {
            const registry = AtomRegistry.make()
            const atom = atoms.characterReplica(key)
            const unmount = registry.mount(atom)
            const replica = yield* waitReplica(registry, atom)
            registry.mount(replica.character)
            registry.mount(replica.characterInitialized)
            return { registry, atom, unmount, replica }
          })
        const characterName = (
          registry: AtomRegistry.AtomRegistry,
          replica: CharacterRuntime,
          expected: string,
        ) =>
          eventually(
            check(() => {
              const character = atomValue(registry, replica.character)
              expect(Option.isSome(character)).toBe(true)
              if (Option.isSome(character))
                expect(character.value.name).toBe(expected)
            }),
          )

        const first = yield* open()
        try {
          yield* characterName(first.registry, first.replica, "Patched only")
          expect(
            atomValue(first.registry, first.replica.characterInitialized),
          ).toBe(true)
          yield* patch(first.registry, first.replica, "Edited offline")
          yield* characterName(first.registry, first.replica, "Edited offline")
        } finally {
          first.unmount()
          yield* disposeRegistry(first.registry)
        }

        const second = yield* open()
        try {
          yield* characterName(
            second.registry,
            second.replica,
            "Edited offline",
          )
          expect(yield* entryCount(second.registry, second.replica)).toBe(2)
          const directory = yield* AtomRegistry.getResult(
            second.registry,
            atoms.directory(accountKey({ serverUrl, userId: "bob" })),
          )
          const state = yield* SubscriptionRef.get(directory.service.state)
          expect(state.rows.find((row) => row.id === "fox")?.name).toBe(
            "Edited offline",
          )
        } finally {
          second.unmount()
          yield* disposeRegistry(second.registry)
        }
      }),
  )

  it.live(
    "re-drives the trusted seed after an explicit rebuild repairs a refused bootstrap",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* seedDirectoryCache("bob")
        yield* platform.patchCharacter("bob", "fox", {
          name: "Seed after rebuild",
        })
        const atoms = makeTestAtoms(() => platform)
        const key = replicaKey({ serverUrl, userId: "bob", characterId: "fox" })
        const outfitId = Schema.decodeSync(OutfitId)("cape")
        const open = () =>
          Effect.gen(function* () {
            const registry = AtomRegistry.make()
            const atom = atoms.characterReplica(key)
            const unmount = registry.mount(atom)
            const replica = yield* waitReplica(registry, atom)
            const outfit = replica.outfit(outfitId)
            registry.mount(replica.character)
            registry.mount(replica.characterInitialized)
            registry.mount(replica.outfits)
            registry.mount(outfit)
            return { registry, atom, unmount, replica, outfit }
          })

        const first = yield* open()
        try {
          yield* eventually(
            check(() =>
              expect(
                atomValue(first.registry, first.replica.character),
              ).toMatchObject({
                _tag: "Some",
                value: { name: "Seed after rebuild" },
              }),
            ),
          )
          const docPersisted = yield* Stream.runHead(
            first.replica.docStatsChanges.pipe(
              Stream.filter((stats) => stats.persisted >= 1),
            ),
          ).pipe(Effect.forkScoped)
          first.replica.doc.getText("bio").insert(0, "Durable bio")
          yield* Fiber.join(docPersisted)
        } finally {
          first.unmount()
          yield* disposeRegistry(first.registry)
        }

        const journalDatabase = accountJournalDatabase(
          { serverUrl, userId: "bob" },
          CharacterReplica.journalDatabase({
            userId: "bob",
            characterId: "fox",
          }),
        )
        const journalBefore = yield* platform.journalEntriesFor(journalDatabase)
        expect(journalBefore.length).toBeGreaterThan(1)

        yield* removeProjectionMeta(
          accountProjectionDatabase({ serverUrl, userId: "bob" }),
          String(storeIdFor("fox")),
        )
        const second = yield* open()
        try {
          // The first post-reload reads are refused with the original typed
          // failure because durable rows and progress remain after the meta
          // row was lost; none is converted to a seed, default, or empty value.
          const repair = {
            _tag: "ProjectionRepairRequired",
            reason: "materialization",
          }
          yield* eventually(
            check(() => {
              expectTypedReadFailure(
                second.registry.get(second.replica.character),
                repair,
              )
              expectTypedReadFailure(
                second.registry.get(second.replica.characterInitialized),
                repair,
              )
              expectTypedReadFailure(
                second.registry.get(second.replica.outfits),
                repair,
              )
              expectTypedReadFailure(second.registry.get(second.outfit), repair)
            }),
          )
          second.registry.set(second.replica.rebuildProjection, undefined)
          yield* AtomRegistry.getResult(
            second.registry,
            second.replica.rebuildProjection,
            { suspendOnWaiting: true },
          )
          // The rebuild commit wakes the seed retry; no reload or network.
          yield* eventually(
            check(() =>
              expect(
                atomValue(second.registry, second.replica.character),
              ).toMatchObject({
                _tag: "Some",
                value: { name: "Seed after rebuild" },
              }),
            ),
          )
          expect(
            atomValue(second.registry, second.replica.characterInitialized),
          ).toBe(true)
          expect(atomValue(second.registry, second.replica.outfits).size).toBe(
            0,
          )
          expect(atomValue(second.registry, second.outfit)).toBeUndefined()
          // The rebuild leaves the durable journal and live Yjs document intact.
          expect(yield* platform.journalEntriesFor(journalDatabase)).toEqual(
            journalBefore,
          )
          expect(second.replica.doc.getText("bio").toString()).toBe(
            "Durable bio",
          )
        } finally {
          second.unmount()
          yield* disposeRegistry(second.registry)
        }
      }),
  )

  it.live(
    "a journaled removal rejects later patches and never resurrects the cache",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* platform.removeCharacter("bob", "fox")
        yield* seedDirectoryCache("bob")
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const atom = atoms.characterReplica(
          replicaKey({ serverUrl, userId: "bob", characterId: "fox" }),
        )
        registry.mount(atom)
        const replica = yield* waitReplica(registry, atom)
        registry.mount(replica.character)
        registry.mount(replica.characterInitialized)
        yield* eventually(
          check(() =>
            expect(atomValue(registry, replica.character)).toMatchObject({
              _tag: "None",
            }),
          ),
        )
        expect(atomValue(registry, replica.characterInitialized)).toBe(true)

        // A patch after the removal is journaled but cannot resurrect it.
        yield* patch(registry, replica, "Resurrected")
        expect(atomValue(registry, replica.character)).toMatchObject({
          _tag: "None",
        })
      }),
  )

  it.live(
    "outfit edits and removals survive a reload with their native declared key",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const key = replicaKey({
          serverUrl,
          userId: "alice",
          characterId: "fox",
        })
        const id = yield* Schema.decodeEffect(OutfitId)("cape")
        const outfit = { characterId: "fox", id, name: "Cape" }
        const open = () =>
          Effect.gen(function* () {
            const registry = AtomRegistry.make()
            const atom = atoms.characterReplica(key)
            const unmount = registry.mount(atom)
            const replica = yield* waitReplica(registry, atom)
            const selected = replica.outfit(id)
            registry.mount(selected)
            registry.mount(replica.outfits)
            return { registry, unmount, replica, selected }
          })
        const settle = (
          registry: AtomRegistry.AtomRegistry,
          replica: CharacterRuntime,
        ) =>
          AtomRegistry.getResult(registry, replica.writeOutfit, {
            suspendOnWaiting: true,
          })
        const selectedIs = (
          registry: AtomRegistry.AtomRegistry,
          selected: Atom.Atom<
            AsyncResult.AsyncResult<
              import("../src/character/Outfit.ts").Outfit | undefined,
              unknown
            >
          >,
          predicate: (
            value: import("../src/character/Outfit.ts").Outfit | undefined,
          ) => void,
        ) => eventually(check(() => predicate(atomValue(registry, selected))))

        const first = yield* open()
        try {
          first.registry.set(
            first.replica.writeOutfit,
            OutfitRow.set(outfit).payload,
          )
          yield* settle(first.registry, first.replica)
          yield* selectedIs(first.registry, first.selected, (value) =>
            expect(value).toEqual(outfit),
          )
          first.registry.set(
            first.replica.writeOutfit,
            OutfitRow.patch({ characterId: "fox", id }, { name: "Travel" })
              .payload,
          )
          yield* settle(first.registry, first.replica)
          yield* selectedIs(first.registry, first.selected, (value) =>
            expect(value?.name).toBe("Travel"),
          )
        } finally {
          first.unmount()
          yield* disposeRegistry(first.registry)
        }

        const second = yield* open()
        try {
          yield* selectedIs(second.registry, second.selected, (value) =>
            expect(value?.name).toBe("Travel"),
          )
          second.registry.set(
            second.replica.writeOutfit,
            OutfitRow.remove({ characterId: "fox", id }).payload,
          )
          yield* settle(second.registry, second.replica)
          yield* selectedIs(second.registry, second.selected, (value) =>
            expect(value).toBeUndefined(),
          )
        } finally {
          second.unmount()
          yield* disposeRegistry(second.registry)
        }

        const third = yield* open()
        try {
          yield* selectedIs(third.registry, third.selected, (value) =>
            expect(value).toBeUndefined(),
          )
        } finally {
          third.unmount()
          yield* disposeRegistry(third.registry)
        }
      }),
  )

  it.live(
    "only successful character writes increment the scalar commit counter",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const atom = atoms.characterReplica(
          replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
        )
        registry.mount(atom)
        const replica = yield* waitReplica(registry, atom)
        const commits = () => replica.scalarCommits
        expect(yield* commits()).toBe(0)

        registry.set(
          replica.writeCharacter,
          CharacterRow.set({
            id: "fox",
            name: "Fox",
            species: "fox",
            status: "draft",
            isArchived: false,
          }).payload,
        )
        yield* AtomRegistry.getResult(registry, replica.writeCharacter, {
          suspendOnWaiting: true,
        })
        expect(yield* commits()).toBe(1)

        const id = yield* Schema.decodeEffect(OutfitId)("cape")
        registry.set(
          replica.writeOutfit,
          OutfitRow.set({ characterId: "fox", id, name: "Cape" }).payload,
        )
        yield* AtomRegistry.getResult(registry, replica.writeOutfit, {
          suspendOnWaiting: true,
        })
        const persisted = yield* Stream.runHead(
          replica.docStatsChanges.pipe(
            Stream.filter((stats) => stats.persisted >= 1),
          ),
        ).pipe(Effect.forkScoped)
        replica.doc.getText("bio").insert(0, "text")
        yield* Fiber.join(persisted)
        expect(yield* commits()).toBe(1)

        yield* patch(registry, replica, "One")
        yield* patch(registry, replica, "Two")
        expect(yield* commits()).toBe(3)
      }),
  )

  it.live(
    "only structured character writes await projection materialization",
    () =>
      Effect.sync(() => {
        const { awaitsStructuredMaterialization } = CharacterReplica
        const document = "CharacterDocumentUpdated.v1"
        expect(awaitsStructuredMaterialization(CharacterRow.tag)).toBe(true)
        expect(awaitsStructuredMaterialization(OutfitRow.tag)).toBe(true)
        expect(awaitsStructuredMaterialization(document)).toBe(false)
        expect(awaitsStructuredMaterialization("anything-else")).toBe(false)
      }),
  )

  it.live(
    "a document-only write settles while a structured journal scan is blocked",
    () =>
      Effect.gen(function* () {
        const entriesGate = yield* Deferred.make<void>()
        const entriesStarted = yield* Deferred.make<void>()
        const platform = localPlatform({ entriesGate, entriesStarted })
        yield* Effect.addFinalizer(() =>
          Deferred.succeed(entriesGate, undefined),
        )
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const atom = atoms.characterReplica(
          replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
        )
        registry.mount(atom)
        const replica = yield* waitReplica(registry, atom)
        // No character query is mounted: the projection runtime stays unopened,
        // so only an incorrect afterWrite materialization could scan entries.
        registry.mount(replica.docStats)
        yield* eventually(
          check(() =>
            expect(atomValue(registry, replica.docStats).persisted).toBe(0),
          ),
        )
        platform.armEntriesGate()
        replica.doc.getText("bio").insert(0, "offline text")
        // The Yjs update reached the durable journal without any structured
        // journal scan (the gate was never taken).
        yield* eventually(
          check(() =>
            expect(atomValue(registry, replica.docStats).persisted).toBe(1),
          ),
        )
        const scan = yield* Deferred.poll(entriesStarted)
        expect(scan._tag).toBe("None")
        expect(yield* platform.journalEntryCount("alice", "fox")).toBe(1)
      }),
  )

  it.live(
    "bookmarks, preferences, and two characters share one lazy account projection open",
    () =>
      Effect.gen(function* () {
        const opens: Array<string> = []
        const factory: IDBFactory = {
          open(name, version) {
            opens.push(name)
            return version === undefined
              ? indexedDB.open(name)
              : indexedDB.open(name, version)
          },
          deleteDatabase: (name) => indexedDB.deleteDatabase(name),
          cmp: (first, second) => indexedDB.cmp(first, second),
          databases: () =>
            indexedDB.databases === undefined
              ? Promise.resolve([])
              : indexedDB.databases(),
        }
        const platform = localPlatform()
        const atoms = makeReplicaAtoms(() => platform, {
          indexedDb: Layer.succeed(
            IndexedDb.IndexedDb,
            IndexedDb.make({ indexedDB: factory, IDBKeyRange }),
          ),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const fox = atoms.characterReplica(
          replicaKey({ ...aliceAccount, characterId: "fox" }),
        )
        const wolf = atoms.characterReplica(
          replicaKey({ ...aliceAccount, characterId: "wolf" }),
        )
        const bookmarks = atoms.bookmarks(aliceAccount).query(ReadBookmarks)(
          undefined,
        )
        const preferences = atoms
          .preferences(aliceAccount)
          .query(ReadPreferences)(undefined)
        const account = accountKey(aliceAccount)
        const directory = atoms.directory(account)
        registry.mount(atoms.accountRuntime(account))
        registry.mount(fox)
        registry.mount(wolf)
        registry.mount(bookmarks)
        registry.mount(preferences)
        registry.mount(directory)
        yield* waitReplica(registry, fox)
        yield* waitReplica(registry, wolf)
        yield* eventually(
          check(() => {
            expect(AsyncResult.isSuccess(registry.get(bookmarks))).toBe(true)
            expect(AsyncResult.isSuccess(registry.get(preferences))).toBe(true)
          }),
        )
        yield* eventually(
          check(() =>
            expect(AsyncResult.isSuccess(registry.get(directory))).toBe(true),
          ),
        )
        const database = accountProjectionDatabase(aliceAccount)
        expect(opens.filter((name) => name === database)).toHaveLength(1)
      }),
  )

  it.live(
    "an unobserved character releases its replica after the idle TTL",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeTestAtoms(() => platform)
        const registry = AtomRegistry.make({
          defaultIdleTTL: 50,
          timeoutResolution: 10,
        })
        const atom = atoms.characterReplica(
          replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
        )
        const unmount = registry.mount(atom)
        const replica = yield* waitReplica(registry, atom)

        unmount()
        yield* waitDestroyed(replica.doc)
        yield* disposeRegistry(registry)
      }),
  )

  it.live("a failing remote does not unload the local replica", () =>
    Effect.gen(function* () {
      const platform = localPlatform({ failingIdentity: true })
      const atoms = makeTestAtoms(() => platform)
      const registry = AtomRegistry.make()
      const atom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
      )
      const replica = yield* waitReplica(registry, atom)

      yield* patch(registry, replica, "Local despite expiry")
      expect(yield* entryCount(registry, replica)).toBeGreaterThan(0)
      expect(replica.doc.isDestroyed).toBe(false)
      yield* disposeRegistry(registry)
    }),
  )

  it.live("a failing native key-value store fails replica initialization", () =>
    Effect.gen(function* () {
      const platform = localPlatform({ failingStorage: true })
      const atoms = makeTestAtoms(() => platform)
      const registry = AtomRegistry.make()
      const atom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
      )
      const unmount = registry.mount(atom)
      yield* eventually(
        check(() => {
          const result = registry.get(atom)
          expect(AsyncResult.isFailure(result)).toBe(true)
          if (AsyncResult.isFailure(result)) {
            expect(Cause.pretty(result.cause)).toContain("storage denied")
          }
        }),
      )
      unmount()
      yield* disposeRegistry(registry)
    }),
  )

  it.live("preferences identity remains in persistent native storage", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      const atoms = makeTestAtoms(() => platform)
      const graph = atoms.preferences(aliceAccount)
      const values = graph.query(ReadPreferences)(undefined)
      const registry = AtomRegistry.make()
      yield* Effect.addFinalizer(() => disposeRegistry(registry))
      registry.mount(values)
      yield* waitReplica(registry, values)
      const key = "preferences-eventlog-identity:alice"
      const storedIdentity = platform.persistentValues.get(key)
      expect(storedIdentity).toBeDefined()

      registry.reset()
      registry.mount(values)
      yield* waitReplica(registry, values)
      expect(platform.persistentValues.get(key)).toBe(storedIdentity)
    }),
  )
})
