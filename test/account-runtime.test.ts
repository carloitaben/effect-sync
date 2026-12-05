import { RegistryProvider, useAtomValue } from "@effect/atom-react"
import { describe, expect, it, vi } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { Base64, SchemaBinary } from "effect/encoding"
import { EventJournal, EventLogRemote } from "effect/eventlog"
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
import { createElement } from "react"
import { renderToStaticMarkup } from "react-dom/server"
import {
  bookmarkStoreIdFor,
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
  bookmarksJournalDatabaseFor,
  type Bookmark,
} from "../src/bookmarks/Bookmarks.ts"
import {
  CharacterRow,
  OutfitRow,
  storeIdFor,
} from "../src/character/Character.ts"
import { OutfitId } from "../src/character/Outfit.ts"
import {
  preferenceStoreIdFor,
  ReadPreferences,
  WritePreference,
  preferencesJournalDatabaseFor,
  UserPreferenceAssignment,
  userPreferenceDefaults,
} from "../src/preferences/Preferences.ts"
import {
  replicaAddressForDatabase,
  resolveReplicaAddress,
} from "../src/replication/ReplicaPlatform.ts"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"
import type { CharacterRuntime } from "../src/sync/CharacterRuntime.ts"
import { makeJournalHintPoster } from "../src/sync/JournalHints.ts"
import {
  type AccountKey,
  AccountRuntime,
  accountKey,
  accountJournalDatabase,
  makeReplicaAtoms,
  replicaAtoms,
  replicaKey,
  useReplicaState,
} from "../src/sync/ReplicaRuntime.ts"
import { testReplicaLease } from "./replicaLease.ts"

const aliceFoxConfig = { userId: "alice", characterId: "fox" }
const aliceFoxDatabase = CharacterReplica.journalDatabase(aliceFoxConfig)
import { check, eventually } from "./harness.ts"

/** Tagged assertion failure so retried fixture effects keep one error type. */
class FixtureFailure extends Data.TaggedError("FixtureFailure")<{
  readonly message: string
}> {}
const fixtureFailure = (message: string) => new FixtureFailure({ message })

const serverUrl = "http://localhost:1"
const bookmarkDate = new Date("2025-01-01T00:00:00.000Z")
const aliceAccount = { serverUrl, userId: "alice" }
const aliceFoxAddress = resolveReplicaAddress(aliceFoxDatabase, aliceAccount)
const aliceFoxOfflineKey = aliceFoxAddress.offlineKey
const aliceFoxRemoteIdKey = aliceFoxAddress.remoteIdKey
const testRemoteId = Schema.decodeSync(EventJournal.RemoteId)(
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
  readonly failingDirectoryCache?: boolean
  readonly directoryCacheGate?: Deferred.Deferred<void>
  readonly directoryCacheStarted?: Deferred.Deferred<void>
  readonly journalWriteGate?: Deferred.Deferred<void>
  readonly journalWriteStarted?: Deferred.Deferred<void>
  readonly resetGeneration?: () => Effect.Effect<string>
}) => {
  let persistentWrites = 0
  let generation = "0"
  const directoryCacheGate = options?.directoryCacheGate
  const directoryCacheStarted = options?.directoryCacheStarted
  const persistent = memoryKeyValueStore(
    (key) => {
      if (!key.startsWith("directory-snapshot:")) return Effect.void
      if (directoryCacheGate !== undefined) {
        return Effect.gen(function* () {
          if (directoryCacheStarted !== undefined) {
            yield* Deferred.succeed(directoryCacheStarted, undefined)
          }
          yield* Deferred.await(directoryCacheGate)
        })
      }
      if (options?.failingDirectoryCache === true) {
        return Effect.fail(
          new KeyValueStore.KeyValueStoreError({
            method: "get",
            message: "directory cache unavailable",
          }),
        )
      }
      return Effect.void
    },
    () => {
      persistentWrites++
    },
  )
  const session = memoryKeyValueStore()
  let remoteStarts = 0
  let remoteStops = 0
  let protocolStarts = 0
  let protocolStops = 0
  const journalStarts: Array<string> = []
  const journalStops: Array<string> = []
  const journals = new Map<string, EventJournal.EventJournal["Service"]>()
  const identityLocks = new Map<string, Semaphore.Semaphore>()
  const journalWriteGate = options?.journalWriteGate
  const journalWriteStarted = options?.journalWriteStarted
  const journalFor = (database: string) => {
    const existing = journals.get(database)
    if (existing !== undefined) return existing
    const native = Effect.runSync(EventJournal.makeMemory)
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
  const journalLayer = (database: string) =>
    Layer.effect(
      EventJournal.EventJournal,
      Effect.acquireRelease(
        Effect.sync(() => {
          journalStarts.push(database)
          return journalFor(database)
        }),
        () => Effect.sync(() => void journalStops.push(database)),
      ),
    )
  const platform: CharacterReplica.ReplicaPlatform = {
    resolveAddress: replicaAddressForDatabase,
    acquireReplicaLease: (database) =>
      Effect.sync(() =>
        testReplicaLease(
          database,
          (options?.resetGeneration?.() ?? Effect.succeed("1")).pipe(
            Effect.tap((next) => Effect.sync(() => (generation = next))),
          ),
          generation,
          options?.resetGeneration !== undefined,
        ),
      ),
    recoveryHints: Stream.empty,
    withIdentityLock: (account, effect) => {
      let lock = identityLocks.get(account)
      if (lock === undefined) {
        lock = Semaphore.makeUnsafe(1)
        identityLocks.set(account, lock)
      }
      return lock.withPermit(effect)
    },
    journal: (lease) => journalLayer(lease.database),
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
        ? Effect.die(fixtureFailure("session expired"))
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
  const directoryJournal = (database: string) =>
    Layer.succeed(EventJournal.EventJournal, journalFor(database))
  return {
    ...platform,
    // Precise-typed view of the same layer: the platform interface erases its
    // acquisition error, tests use the layer directly.
    journalLayer,
    directoryJournal,
    journalStarts,
    journalStops,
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
    acknowledgeCharacter: (userId: string, characterId: string) =>
      journalFor(
        accountJournalDatabase(
          { serverUrl, userId },
          CharacterReplica.journalDatabase({ userId, characterId }),
        ),
      )
        .withRemoteUncommited(testRemoteId, () => Effect.void)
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
        return yield* fixtureFailure("replica is not ready")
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
      return yield* fixtureFailure("debug state is not ready")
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
    // Registry mutation atoms erase their failure type at the atom seam; a
    // failed write dies instead of surfacing here.
    const write = replica.writeCharacter as Atom.Atom<
      AsyncResult.AsyncResult<unknown, FixtureFailure>
    >
    yield* AtomRegistry.getResult(registry, write, {
      suspendOnWaiting: true,
    }).pipe(Effect.orDie)
  })

const atomValue = <A, E>(
  registry: AtomRegistry.AtomRegistry,
  atom: Atom.Atom<AsyncResult.AsyncResult<A, E>>,
) => {
  const result = registry.get(atom)
  if (!AsyncResult.isSuccess(result)) {
    throw fixtureFailure("atom value is not ready")
  }
  return result.value
}

const waitDestroyed = (doc: import("yjs").Doc) =>
  eventually(
    check(() => expect(doc.isDestroyed).toBe(true)),
    2000,
  )

const disposeRegistry = (registry: AtomRegistry.AtomRegistry) =>
  Effect.sync(() => registry.dispose())

const directoryCacheKey = (userId: string) =>
  `directory-snapshot:${new URL(serverUrl).toString().replace(/\/+$/, "")}:${userId}`

const seedDirectoryCache = (
  platform: ReturnType<typeof localPlatform>,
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
) =>
  platform.persistentValues.set(
    directoryCacheKey(userId),
    JSON.stringify({
      snapshot: [
        {
          id: "fox",
          name: "Cached name",
          species: "fox",
          status: "active",
          isArchived: false,
          role: "owner",
        },
      ],
      snapshotKnown: true,
      overlays,
    }),
  )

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
  const result = useAtomValue(
    graph.query(bookmarkStoreIdFor("alice"), ReadBookmarks)(undefined),
  )
  return createElement("span", null, result._tag)
}

function PreferencesStateProbe() {
  const graph = replicaAtoms.preferences(aliceAccount)
  const result = useAtomValue(
    graph.query(
      preferenceStoreIdFor(aliceAccount.userId),
      ReadPreferences,
    )(undefined),
  )
  return createElement("span", null, result._tag)
}

describe("account-keyed replica atoms", () => {
  it.live(
    "resets before startup and discards pending data on replacement",
    () =>
      Effect.gen(function* () {
        let resets = 0
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: () =>
            Effect.succeed({
              _tag: "Snapshot",
              userId: "alice",
              rows: [
                {
                  id: "fox",
                  name: "Accepted",
                  species: "fox",
                  status: "active",
                  isArchived: false,
                  role: "owner",
                },
              ],
            }),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const key = replicaKey({ ...account, characterId: "fox" })
        const journalStartsBeforeReset = platform.journalStarts.length
        yield* atoms.resetCharacter(registry, key)
        expect(resets).toBe(1)
        expect(platform.journalStarts).toHaveLength(journalStartsBeforeReset)

        const character = atoms.characterReplica(key)
        registry.mount(character)
        yield* eventually(
          check(() => {
            expect(AsyncResult.isSuccess(registry.get(directory))).toBe(true)
            expect(AsyncResult.isSuccess(registry.get(character))).toBe(true)
          }),
        )
        const oldReplica = yield* waitReplica(registry, character)
        const oldDoc = oldReplica.doc
        expect(platform.journalStarts.at(-1)).toMatch(/:1$/)
        registry.mount(oldReplica.debug)
        yield* oldReplica.disconnect
        registry.set(
          oldReplica.writeCharacter,
          CharacterRow.set({
            id: "fox",
            name: "Offline stale edit",
            species: "fox",
            status: "active",
            isArchived: false,
          }).payload,
        )
        yield* AtomRegistry.getResult(registry, oldReplica.writeCharacter, {
          suspendOnWaiting: true,
        })
        oldDoc.getText("bio").insert(0, "offline text")
        yield* eventually(
          Effect.gen(function* () {
            const value = registry.get(oldReplica.debug)
            if (
              !AsyncResult.isSuccess(value) ||
              value.value.journalEntries < 2
            ) {
              return yield* fixtureFailure("offline journal writes are pending")
            }
          }),
        )

        yield* atoms.resetCharacter(registry, key)
        expect(resets).toBe(2)
        yield* waitDestroyed(oldDoc)

        const replica = yield* eventually(
          Effect.gen(function* () {
            const value = registry.get(character)
            if (!AsyncResult.isSuccess(value) || value.value.doc === oldDoc) {
              return yield* fixtureFailure("replacement replica is pending")
            }
            return value.value
          }),
        )
        expect(replica.doc.isDestroyed).toBe(false)
        expect(replica.doc).not.toBe(oldDoc)
        registry.mount(replica.character)
        yield* eventually(
          Effect.gen(function* () {
            const value = registry.get(replica.character)
            if (!AsyncResult.isSuccess(value)) {
              return yield* fixtureFailure("replacement character is pending")
            }
            expect(value.value).toMatchObject({
              _tag: "Some",
              value: { name: "Accepted" },
            })
          }),
        )
        expect(replica.doc.getText("bio").length).toBe(0)
        expect(atomValue(registry, replica.sync)).toMatchObject({
          wantsOnline: false,
        })
        expect(platform.journalStarts.length).toBeGreaterThan(
          journalStartsBeforeReset,
        )
        expect(platform.journalStarts.at(-1)).toMatch(/:2$/)
      }),
  )

  it.live(
    "explicitly closes the character layer owned by its atom runtime",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const key = replicaKey({
          serverUrl,
          userId: "alice",
          characterId: "fox",
        })
        const atom = atoms.characterReplica(key)
        registry.mount(atom)
        const replica = yield* waitReplica(registry, atom)
        const originalDoc = replica.doc

        yield* atoms.replaceCharacter(registry, key)
        yield* waitDestroyed(originalDoc)
        expect(registry.get(atom)._tag).toBe("Success")
        registry.set(
          replica.writeCharacter,
          CharacterRow.patch("fox", { name: "must not revive" }).payload,
        )
        const staleWrite = yield* Effect.exit(
          AtomRegistry.getResult(registry, replica.writeCharacter, {
            suspendOnWaiting: true,
          }),
        )
        expect(staleWrite._tag).toBe("Failure")

        const replacement = yield* waitReplica(registry, atom)
        expect(replacement.doc).not.toBe(originalDoc)
        expect(replacement.doc.isDestroyed).toBe(false)
        yield* eventually(check(() => expect(platform.protocolStarts).toBe(1)))
      }),
  )

  it.live("directory runtime receives the read-only journal port", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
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

  it.live(
    "bookmark query and commands are account-bound and share the account socket",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
        const account = { serverUrl, userId: "bookmark-user" }
        const registry = AtomRegistry.make()
        const bookmarks = atoms.bookmarks(account)
        const spaceId = bookmarkStoreIdFor(account.userId)
        const bookmarkAtom = bookmarks.query(spaceId, ReadBookmarks)(undefined)
        const write = bookmarks.mutation(spaceId, WriteBookmark)
        expect(
          atoms.bookmarks(account).query(spaceId, ReadBookmarks)(undefined),
        ).toBe(bookmarkAtom)
        expect(
          atoms
            .bookmarks({ ...account, serverUrl: `${serverUrl}/other` })
            .query(
              spaceId,
              ReadBookmarks,
            )(undefined),
        ).not.toBe(bookmarkAtom)

        const unmountBookmarks = registry.mount(bookmarkAtom)
        const preferencesGraph = atoms.preferences(account)
        const preferences = preferencesGraph.query(
          preferenceStoreIdFor(account.userId),
          ReadPreferences,
        )(undefined)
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
        const other = atoms
          .bookmarks(otherAccount)
          .query(
            bookmarkStoreIdFor(otherAccount.userId),
            ReadBookmarks,
          )(undefined)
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
    "resets once when fresh directory authority downgrades to viewer",
    () =>
      Effect.gen(function* () {
        let resets = 0
        let role: "owner" | "viewer" = "owner"
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: () =>
            Effect.succeed({
              _tag: "Snapshot",
              userId: "alice",
              rows: [
                {
                  id: "fox",
                  name: "Accepted",
                  species: "fox",
                  status: "active",
                  isArchived: false,
                  role,
                },
              ],
            }),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        const authority = atoms.editorAuthority(rawKey)
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        const membership = yield* directoryRuntime.service.membership("fox")
        expect(membership).toMatchObject({
          _tag: "ConfirmedMember",
          role: "owner",
        })
        registry.set(
          authority,
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const oldReplica = yield* waitReplica(registry, character)
        const oldDoc = oldReplica.doc
        registry.mount(oldReplica.editorAccess)
        yield* eventually(
          check(() =>
            expect(registry.get(oldReplica.editorAccess)).toMatchObject({
              _tag: "Some",
              value: { permission: { _tag: "Member", role: "owner" } },
            }),
          ),
        )

        role = "viewer"
        yield* directoryRuntime.service.refreshSnapshot
        const viewerMembership =
          yield* directoryRuntime.service.membership("fox")
        expect(viewerMembership).toMatchObject({
          _tag: "ConfirmedMember",
          role: "viewer",
        })
        yield* eventually(check(() => expect(resets).toBe(1)))
        yield* waitDestroyed(oldDoc)
        const replacement = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(character)
            if (
              !AsyncResult.isSuccess(current) ||
              current.value.doc === oldDoc
            ) {
              return yield* fixtureFailure("viewer incarnation is pending")
            }
            return current.value
          }),
        )
        expect(resets).toBe(1)
        expect(replacement.doc.isDestroyed).toBe(false)
        registry.mount(replacement.editorAccess)
        yield* eventually(
          check(() =>
            expect(registry.get(replacement.editorAccess)).toMatchObject({
              _tag: "Some",
              value: {
                permission: { _tag: "Member", role: "viewer" },
                accessAllowed: true,
              },
            }),
          ),
        )
        yield* directoryRuntime.service.refreshSnapshot
        expect(resets).toBe(1)
      }),
  )

  it.live(
    "a viewer downgrade resumes read-only sync once and preserves a later manual pause",
    () =>
      Effect.gen(function* () {
        let resets = 0
        let role: "owner" | "viewer" = "owner"
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        platform.sessionValues.set(aliceFoxOfflineKey, "1")
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: () =>
            Effect.succeed({
              _tag: "Snapshot",
              userId: "alice",
              rows: [
                {
                  id: "fox",
                  name: "Accepted",
                  species: "fox",
                  status: "active",
                  isArchived: false,
                  role,
                },
              ],
            }),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const editor = yield* waitReplica(registry, character)
        const editorDoc = editor.doc
        registry.mount(editor.editorAccess)
        // The editor chose manual offline before the downgrade.
        expect(platform.sessionValues.has(aliceFoxOfflineKey)).toBe(true)
        expect(platform.remoteStarts).toBe(0)

        role = "viewer"
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(check(() => expect(resets).toBe(1)))
        yield* waitDestroyed(editorDoc)
        const viewer = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(character)
            if (
              !AsyncResult.isSuccess(current) ||
              current.value.doc === editorDoc
            ) {
              return yield* fixtureFailure("viewer incarnation is pending")
            }
            return current.value
          }),
        )
        registry.mount(viewer.editorAccess)
        yield* eventually(
          check(() =>
            expect(registry.get(viewer.editorAccess)).toMatchObject({
              _tag: "Some",
              value: {
                permission: { _tag: "Member", role: "viewer" },
                accessAllowed: true,
              },
            }),
          ),
        )
        // The downgraded character resumes normal read-only sync: only its
        // manual offline marker is cleared and the transport opens.
        yield* eventually(
          check(() =>
            expect(platform.sessionValues.has(aliceFoxOfflineKey)).toBe(false),
          ),
        )
        yield* eventually(
          check(() =>
            expect(atomValue(registry, viewer.sync).wantsOnline).toBe(true),
          ),
        )
        yield* eventually(
          check(() => expect(platform.remoteStarts).toBeGreaterThan(0)),
        )

        // The user may pause again. Repeated viewer snapshots must not undo it.
        yield* viewer.disconnect
        expect(platform.sessionValues.has(aliceFoxOfflineKey)).toBe(true)
        expect(atomValue(registry, viewer.sync)).toMatchObject({
          wantsOnline: false,
        })
        const startsAfterPause = platform.remoteStarts
        const beforeRefresh = registry.get(viewer.editorAccess)
        yield* directoryRuntime.service.refreshSnapshot
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(
          check(() =>
            expect(registry.get(viewer.editorAccess)).not.toBe(beforeRefresh),
          ),
        )
        expect(resets).toBe(1)
        expect(platform.sessionValues.has(aliceFoxOfflineKey)).toBe(true)
        expect(atomValue(registry, viewer.sync)).toMatchObject({
          wantsOnline: false,
        })
        expect(platform.remoteStarts).toBe(startsAfterPause)
      }),
  )

  it.live(
    "re-arms only for a newer confirmed editor grant before a later downgrade",
    () =>
      Effect.gen(function* () {
        let resets = 0
        let role: "owner" | "viewer" = "owner"
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: () =>
            Effect.succeed({
              _tag: "Snapshot",
              userId: "alice",
              rows: [
                {
                  id: "fox",
                  name: "Accepted",
                  species: "fox",
                  status: "active",
                  isArchived: false,
                  role,
                },
              ],
            }),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const editorReplica = yield* waitReplica(registry, character)
        const editorDoc = editorReplica.doc
        registry.mount(editorReplica.editorAccess)

        role = "viewer"
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(check(() => expect(resets).toBe(1)))
        yield* waitDestroyed(editorDoc)
        const viewerReplica = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(character)
            if (
              !AsyncResult.isSuccess(current) ||
              current.value.doc === editorDoc
            ) {
              return yield* fixtureFailure("viewer incarnation is pending")
            }
            return current.value
          }),
        )
        registry.mount(viewerReplica.editorAccess)
        yield* eventually(
          check(() =>
            expect(registry.get(viewerReplica.editorAccess)).toMatchObject({
              _tag: "Some",
              value: {
                permission: { _tag: "Member", role: "viewer" },
              },
            }),
          ),
        )

        // A re-render re-writes an equal authority value; that is not a new
        // grant and must not flip the replacement back to editor access.
        const beforeReemit = registry.get(viewerReplica.editorAccess)
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        yield* eventually(
          check(() => {
            const reemitted = registry.get(viewerReplica.editorAccess)
            expect(reemitted).not.toBe(beforeReemit)
            expect(reemitted).toMatchObject({
              _tag: "Some",
              value: {
                permission: { _tag: "Member", role: "viewer" },
              },
            })
          }),
        )

        // The rebuilt activation re-observes the same authority; repeated
        // confirmed viewer snapshots must stay quiescent.
        yield* directoryRuntime.service.refreshSnapshot
        yield* directoryRuntime.service.refreshSnapshot
        expect(resets).toBe(1)

        // A directory-confirmed editor grant is new evidence and re-arms.
        role = "owner"
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(
          check(() =>
            expect(registry.get(viewerReplica.editorAccess)).toMatchObject({
              _tag: "Some",
              value: {
                permission: { _tag: "Member", role: "owner" },
              },
            }),
          ),
        )

        // A real later downgrade resets exactly once more.
        role = "viewer"
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(check(() => expect(resets).toBe(2)))
        yield* waitDestroyed(viewerReplica.doc)
        expect(registry.get(character)).toMatchObject({ _tag: "Success" })
      }),
  )

  it.live(
    "classifies the first authority after mount as inherited evidence",
    () =>
      Effect.gen(function* () {
        let resets = 0
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: () =>
            Effect.succeed({
              _tag: "Snapshot",
              userId: "alice",
              rows: [
                {
                  id: "fox",
                  name: "Accepted",
                  species: "fox",
                  status: "active",
                  isArchived: false,
                  role: "viewer",
                },
              ],
            }),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const replica = yield* waitReplica(registry, character)
        registry.mount(replica.editorAccess)
        // No authority existed at mount. The first Some that arrives is the
        // inherited observation, so the accepted viewer snapshot is newer.
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        yield* eventually(check(() => expect(resets).toBe(1)))
        yield* waitDestroyed(replica.doc)
      }),
  )

  it.live(
    "lets a newer directory editor grant override a stale no-access authority after mount",
    () =>
      Effect.gen(function* () {
        let resets = 0
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: () =>
            Effect.succeed({
              _tag: "Snapshot",
              userId: "alice",
              rows: [
                {
                  id: "fox",
                  name: "Accepted",
                  species: "fox",
                  status: "active",
                  isArchived: false,
                  role: "owner",
                },
              ],
            }),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const replica = yield* waitReplica(registry, character)
        registry.mount(replica.editorAccess)
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: { _tag: "NoAccess", refreshError: undefined },
          }),
        )
        yield* eventually(
          check(() =>
            expect(registry.get(replica.editorAccess)).toMatchObject({
              _tag: "Some",
              value: {
                permission: { _tag: "Member", role: "owner" },
                accessAllowed: true,
              },
            }),
          ),
        )
        // A stale no-access authority must not discard a newer editor grant.
        expect(resets).toBe(0)
      }),
  )

  it.live(
    "retries the accepted refetch after a failed reset without a second durable discard",
    () =>
      Effect.gen(function* () {
        let resets = 0
        let calls = 0
        let heal = false
        let role: "owner" | "viewer" = "owner"
        const fetchSnapshot = () => {
          calls++
          // 1: initial owner snapshot, 2: viewer snapshot that triggers the
          // reset, 3+: the reset's refetch fails until the test heals it.
          if (calls >= 3 && !heal) {
            return Effect.fail({
              _tag: "Unavailable" as const,
              cause: "transient directory failure",
            })
          }
          return Effect.succeed({
            _tag: "Snapshot" as const,
            userId: "alice",
            rows: [
              {
                id: "fox",
                name: "Accepted",
                species: "fox",
                status: "active",
                isArchived: false,
                role,
              },
            ],
          })
        }
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: fetchSnapshot,
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const editorReplica = yield* waitReplica(registry, character)
        registry.mount(editorReplica.editorAccess)
        registry.mount(atoms.resetFailed(rawKey))

        role = "viewer"
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(check(() => expect(resets).toBe(1)))
        yield* eventually(
          check(() =>
            expect(registry.get(atoms.resetFailed(rawKey))).toBe(true),
          ),
        )
        // The rebuild happened before the refetch, so the selector is a new
        // healthy activation, never a destroyed document behind Success.
        yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(character)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("rebuilt activation is pending")
            }
            if (current.value.doc === editorReplica.doc) {
              return yield* fixtureFailure("old activation is still exposed")
            }
            expect(current.value.doc.isDestroyed).toBe(false)
          }),
        )

        // The next trusted snapshot retries. Stage awareness means the durable
        // generation is not advanced a second time.
        heal = true
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(
          check(() =>
            expect(registry.get(atoms.resetFailed(rawKey))).toBe(false),
          ),
        )
        expect(resets).toBe(1)
        const recovered = yield* waitReplica(registry, character)
        expect(recovered.doc.isDestroyed).toBe(false)
      }),
  )

  it.live(
    "clears a stale resetFailed alert on a newer trusted editor grant",
    () =>
      Effect.gen(function* () {
        let resets = 0
        let calls = 0
        let role: "owner" | "viewer" = "owner"
        const fetchSnapshot = () => {
          calls++
          // 1: initial owner snapshot, 2: viewer snapshot that triggers the
          // reset, 3: the reset's refetch fails, 4: owner regrant, 5: viewer
          // loss again, 6: its reset refetch succeeds.
          if (calls === 3) {
            return Effect.fail({
              _tag: "Unavailable" as const,
              cause: "transient directory failure",
            })
          }
          return Effect.succeed({
            _tag: "Snapshot" as const,
            userId: "alice",
            rows: [
              {
                id: "fox",
                name: "Accepted",
                species: "fox",
                status: "active",
                isArchived: false,
                role,
              },
            ],
          })
        }
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: fetchSnapshot,
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const replica = yield* waitReplica(registry, character)
        registry.mount(replica.editorAccess)
        registry.mount(atoms.resetFailed(rawKey))

        role = "viewer"
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(check(() => expect(resets).toBe(1)))
        yield* eventually(
          check(() =>
            expect(registry.get(atoms.resetFailed(rawKey))).toBe(true),
          ),
        )

        // A newer trusted editor grant ends the failed cycle: the alert clears
        // and the next loss must bump the durable generation again.
        role = "owner"
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(
          check(() =>
            expect(registry.get(atoms.resetFailed(rawKey))).toBe(false),
          ),
        )
        expect(resets).toBe(1)

        role = "viewer"
        yield* directoryRuntime.service.refreshSnapshot
        yield* eventually(check(() => expect(resets).toBe(2)))
        yield* eventually(
          check(() =>
            expect(registry.get(atoms.resetFailed(rawKey))).toBe(false),
          ),
        )
      }),
  )

  it.live(
    "waits for resolved access before uploading a pending startup journal",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        yield* platform.seedCharacter("alice", "fox")
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          gateOnPendingAccess: true,
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const replica = yield* waitReplica(registry, character)
        registry.mount(replica.editorAccess)
        // The pending journal is inherited. Until access resolves, no
        // transport may open, so nothing can upload.
        yield* Effect.sleep("50 millis")
        expect(platform.remoteStarts).toBe(0)
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        yield* eventually(check(() => expect(platform.remoteStarts).toBe(1)))
      }),
  )

  it.live(
    "a fresh no-access start resets once before exposing the replica",
    () =>
      Effect.gen(function* () {
        let resets = 0
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        yield* platform.seedCharacter("alice", "fox")
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          fetchDirectorySnapshot: () =>
            Effect.succeed({
              _tag: "Snapshot",
              userId: "alice",
              rows: [],
            }),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const account = { serverUrl, userId: "alice" }
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: { _tag: "NoAccess", refreshError: undefined },
          }),
        )
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const blocked = yield* waitReplica(registry, character)
        const blockedDoc = blocked.doc
        registry.mount(blocked.editorAccess)

        // The inherited no-access authority is destructive evidence on its own.
        yield* eventually(check(() => expect(resets).toBe(1)))
        yield* waitDestroyed(blockedDoc)
        const replacement = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(character)
            if (
              !AsyncResult.isSuccess(current) ||
              current.value.doc === blockedDoc
            ) {
              return yield* fixtureFailure("blocked incarnation is pending")
            }
            return current.value
          }),
        )
        registry.mount(replacement.editorAccess)
        yield* eventually(
          check(() =>
            expect(registry.get(replacement.editorAccess)).toMatchObject({
              _tag: "Some",
              value: {
                permission: { _tag: "NoAccess" },
                accessAllowed: false,
              },
            }),
          ),
        )
        // Confirming no access again is not a new grant and must not loop.
        yield* directoryRuntime.service.refreshSnapshot
        expect(resets).toBe(1)
        const entries = yield* entryCount(registry, replacement)
        expect(entries).toBe(0)
      }),
  )

  it.live(
    "a fresh viewer with a stale pending journal clears it and starts read sync",
    () =>
      Effect.gen(function* () {
        let resets = 0
        const platform = localPlatform({
          resetGeneration: () =>
            Effect.sync(() => {
              resets++
              return String(resets)
            }),
        })
        const account = { serverUrl, userId: "alice" }
        const logicalDatabase = accountJournalDatabase(
          account,
          CharacterReplica.journalDatabase({
            userId: "alice",
            characterId: "fox",
          }),
        )
        const stale = yield* Schema.encodeEffect(
          SchemaBinary.toCodec(CharacterRow.payload),
        )(
          CharacterRow.set({
            id: "fox",
            name: "Stale editor value",
            species: "fox",
            status: "active",
            isArchived: false,
          }).payload,
        )
        yield* EventJournal.EventJournal.use((journal) =>
          journal.write({
            event: CharacterRow.tag,
            primaryKey: "fox",
            payload: stale,
            effect: () => Effect.void,
          }),
        ).pipe(
          Effect.provide(platform.journalLayer(`${logicalDatabase}:0`)),
          Effect.orDie,
        )
        platform.sessionValues.set(aliceFoxOfflineKey, "1")
        const atoms = makeReplicaAtoms({
          platformFor: () => platform,
          gateOnPendingAccess: true,
          fetchDirectorySnapshot: () =>
            Effect.succeed({
              _tag: "Snapshot",
              userId: "alice",
              rows: [
                {
                  id: "fox",
                  name: "Accepted",
                  species: "fox",
                  status: "active",
                  isArchived: false,
                  role: "viewer",
                },
              ],
            }),
        })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const rawKey = replicaKey({ ...account, characterId: "fox" })
        const directory = atoms.directory(accountKey(account))
        registry.mount(directory)
        const directoryRuntime = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(directory)
            if (!AsyncResult.isSuccess(current)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return current.value
          }),
        )
        yield* directoryRuntime.service.refreshSnapshot
        const character = atoms.characterReplica(rawKey)
        registry.mount(character)
        const blocked = yield* waitReplica(registry, character)
        const blockedDoc = blocked.doc
        registry.mount(blocked.editorAccess)
        // The stale journal gates the transport until access resolves.
        yield* Effect.sleep("50 millis")
        expect(platform.remoteStarts).toBe(0)

        registry.set(
          atoms.editorAuthority(rawKey),
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "viewer",
              refreshError: undefined,
            },
          }),
        )
        yield* eventually(check(() => expect(resets).toBe(1)))
        yield* waitDestroyed(blockedDoc)
        const viewer = yield* eventually(
          Effect.gen(function* () {
            const current = registry.get(character)
            if (
              !AsyncResult.isSuccess(current) ||
              current.value.doc === blockedDoc
            ) {
              return yield* fixtureFailure("viewer incarnation is pending")
            }
            return current.value
          }),
        )
        registry.mount(viewer.editorAccess)
        yield* eventually(
          check(() =>
            expect(registry.get(viewer.editorAccess)).toMatchObject({
              _tag: "Some",
              value: {
                permission: { _tag: "Member", role: "viewer" },
                accessAllowed: true,
              },
            }),
          ),
        )
        yield* eventually(
          check(() =>
            expect(platform.sessionValues.has(aliceFoxOfflineKey)).toBe(false),
          ),
        )
        yield* eventually(
          check(() =>
            expect(atomValue(registry, viewer.sync).wantsOnline).toBe(true),
          ),
        )
        // The accepted read-only replica opens normally after the discard.
        yield* eventually(
          check(() => expect(platform.remoteStarts).toBeGreaterThan(0)),
        )
        const entries = yield* entryCount(registry, viewer)
        expect(entries).toBe(0)
      }),
  )

  it.live("a durable cross-tab hint refreshes the mounted bookmark query", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
      const account = { serverUrl, userId: "bookmark-user" }
      const graph = atoms.bookmarks(account)
      const rows = graph.query(
        bookmarkStoreIdFor(account.userId),
        ReadBookmarks,
      )(undefined)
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
      ).pipe(Effect.provide(platform.journalLayer(database)), Effect.orDie)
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
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
        const account = { serverUrl, userId: "preferences-user" }
        const registry = AtomRegistry.make()
        const peer = AtomRegistry.make()
        const anotherPeer = AtomRegistry.make()
        for (const tab of [registry, peer, anotherPeer]) {
          yield* Effect.addFinalizer(() => disposeRegistry(tab))
        }
        const graph = atoms.preferences(account)
        const spaceId = preferenceStoreIdFor(account.userId)
        const values = graph.query(spaceId, ReadPreferences)(undefined)
        const write = graph.mutation(spaceId, WritePreference)
        expect(
          atoms.preferences(account).query(spaceId, ReadPreferences)(undefined),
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
        const otherSpaceId = preferenceStoreIdFor(otherAccount.userId)
        const otherValues = otherGraph.query(
          otherSpaceId,
          ReadPreferences,
        )(undefined)
        const otherWrite = otherGraph.mutation(otherSpaceId, WritePreference)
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
    "directory cache failure does not block or unload the local replica",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform({ failingDirectoryCache: true })
        yield* platform.seedCharacter("alice", "fox")
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
        yield* patch(registry, replica, "Local despite directory failure")
        yield* eventually(
          check(() => {
            const result = registry.get(directoryAtom)
            expect(AsyncResult.isFailure(result)).toBe(true)
            if (AsyncResult.isFailure(result)) {
              expect(Cause.pretty(result.cause)).toContain(
                "directory cache unavailable",
              )
            }
          }),
        )

        expect(registry.get(characterAtom)).toMatchObject({
          _tag: "Success",
          value: { doc: replica.doc },
        })
        expect(replica.doc.isDestroyed).toBe(false)
        const entries = yield* entryCount(registry, replica)
        expect(entries).toBeGreaterThan(0)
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
    "a character is ready before the delayed directory cache and projects when it arrives",
    () =>
      Effect.gen(function* () {
        const directoryCacheGate = yield* Deferred.make<void>()
        const directoryCacheStarted = yield* Deferred.make<void>()
        const platform = localPlatform({
          directoryCacheGate,
          directoryCacheStarted,
        })
        yield* platform.seedCharacter("alice", "fox")
        seedDirectoryCache(platform, "alice")
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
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

        yield* Deferred.await(directoryCacheStarted)
        const replica = yield* waitReplica(registry, characterAtom)
        yield* patch(registry, replica, "Projected from local journal")
        expect(AsyncResult.isSuccess(registry.get(directoryAtom))).toBe(false)
        const entries = yield* entryCount(registry, replica)
        expect(entries).toBeGreaterThan(0)

        yield* Deferred.succeed(directoryCacheGate, undefined)
        const directory = yield* eventually(
          Effect.gen(function* () {
            const result = registry.get(directoryAtom)
            if (!AsyncResult.isSuccess(result)) {
              return yield* fixtureFailure("directory is not ready")
            }
            return result.value
          }),
        )
        yield* eventually(
          check(() =>
            expect(
              platform.persistentValues.get(directoryCacheKey("alice")),
            ).toContain("Projected from local journal"),
          ),
        )
        const result = yield* directory.service.query({})
        expect(result).toMatchObject([
          { id: "fox", name: "Projected from local journal" },
        ])
        const projectedEntries = yield* entryCount(registry, replica)
        expect(projectedEntries).toBeGreaterThan(0)
        expect(platform.persistentWrites).toBeGreaterThan(0)

        unmountCharacter()
        unmountDirectory()
        unmountAccount()
        yield* disposeRegistry(registry)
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
      seedDirectoryCache(platform, "alice")
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
              return yield* fixtureFailure("directory is not ready")
            }
            return result.value
          }),
        )
        yield* patch(registry, replica, "Local pending edit")
        const commits = yield* replica.scalarCommits
        expect(commits).toBeGreaterThan(0)
        yield* eventually(
          check(() => {
            expect(channels.length).toBeGreaterThan(0)
            expect(
              platform.persistentValues.get(directoryCacheKey("alice")),
            ).toContain('"pending":true')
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
              return yield* fixtureFailure(
                "local projection is not visible yet",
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
              platform.persistentValues.get(directoryCacheKey("alice")),
            ).toContain('"pending":true'),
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
              return yield* fixtureFailure(
                "latest local projection is not visible yet",
              )
            }
            return rows
          }),
        )

        const writesBeforeClose = platform.persistentWrites
        if (channels.length === 0) {
          return yield* fixtureFailure("broadcast channel was not created")
        }
        const messagesBeforeClose = channels.flatMap(
          (channel) => channel.messages,
        )
        expect(messagesBeforeClose.length).toBeGreaterThan(0)
        unmountCharacter()
        characterMounted = false
        yield* waitDestroyed(replica.doc)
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
        ).pipe(
          Effect.provide(platform.journalLayer(aliceFoxAddress.database)),
          Effect.orDie,
        )
        yield* platform.acknowledgeCharacter("alice", "fox")
        // A bounded negative observation catches stale projection and deferred refresh workers.
        yield* Effect.sleep("350 millis")
        expect(platform.persistentWrites).toBe(writesBeforeClose)
        expect(channels.flatMap((channel) => channel.messages)).toHaveLength(
          messagesBeforeClose.length,
        )
        expect(fetchStub).toHaveBeenCalledTimes(1)
        const queryRows = yield* directory.service.query({})
        expect(queryRows).toMatchObject([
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
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
        const reopenedEntries = yield* entryCount(reopened, reopenedReplica)
        expect(reopenedEntries).toBeGreaterThanOrEqual(written)
        yield* disposeRegistry(reopened)
      }),
  )

  it.live("access revocation preserves a user's manual offline choice", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      const key = aliceFoxOfflineKey
      platform.sessionValues.set(key, "1")
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
        const atoms = makeReplicaAtoms({
          platformFor: () => ({
            ...platform,
            recoveryHints: Stream.fromPubSub(hints),
          }),
        })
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
        ).pipe(
          Effect.provide(platform.journalLayer(aliceFoxAddress.database)),
          Effect.orDie,
        )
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
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
        const registry = AtomRegistry.make()
        yield* Effect.addFinalizer(() => disposeRegistry(registry))
        const rawKey = replicaKey({ ...aliceAccount, characterId: "fox" })

        function mountAccountGraphs() {
          const preferencesGraph = atoms.preferences(aliceAccount)
          const preferencesSpace = preferenceStoreIdFor(aliceAccount.userId)
          const preferences = preferencesGraph.query(
            preferencesSpace,
            ReadPreferences,
          )(undefined)
          const preferenceWrite = preferencesGraph.mutation(
            preferencesSpace,
            WritePreference,
          )
          const bookmarksGraph = atoms.bookmarks(aliceAccount)
          const bookmarksSpace = bookmarkStoreIdFor(aliceAccount.userId)
          const bookmarks = bookmarksGraph.query(
            bookmarksSpace,
            ReadBookmarks,
          )(undefined)
          const bookmarkWrite = bookmarksGraph.mutation(
            bookmarksSpace,
            WriteBookmark,
          )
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
        expect(platform.journalStarts).toHaveLength(3)
        expect(new Set(platform.journalStarts).size).toBe(3)
        yield* eventually(check(() => expect(platform.protocolStarts).toBe(1)))
        yield* disposeRegistry(registry)
        yield* waitDestroyed(doc)
        yield* eventually(
          check(() => {
            expect(platform.journalStops).toHaveLength(3)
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
        seedDirectoryCache(platform, "bob", [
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
        const atoms = makeReplicaAtoms({
          platformFor: () => ({
            ...platform,
            directoryJournal: () =>
              Layer.effect(
                EventJournal.EventJournal,
                Deferred.succeed(readStarted, undefined).pipe(
                  Effect.andThen(Effect.never),
                ),
              ),
          }),
        })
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
                return yield* fixtureFailure(
                  "pending directory overlay was not hydrated",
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
          const durableCache = platform.persistentValues.get(
            directoryCacheKey("bob"),
          )
          expect(durableCache).toContain("Pending offline value")
          expect(durableCache).toContain('"pending":true')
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
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
        const registry = AtomRegistry.make()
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
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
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
            _tag: "Expired",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
          }),
        )
        registry.set(
          authority,
          Option.some({
            _tag: "Current",
            permission: {
              _tag: "Member",
              role: "owner",
              refreshError: undefined,
            },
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
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
      const atoms = makeReplicaAtoms({
        platformFor: (account: AccountKey) =>
          account.userId === "alice" ? alicePlatform : bobPlatform,
      })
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
      const aliceEntries = yield* entryCount(aliceRegistry, alice)
      expect(aliceEntries).toBeGreaterThan(0)

      const bob = yield* waitReplica(bobRegistry, bobAtom)
      expect(bob).not.toBe(alice)
      expect(bob.config.userId).toBe("bob")
      const bobEntries = yield* entryCount(bobRegistry, bob)
      expect(bobEntries).toBe(0)

      // The old account's replica cannot become the new account's value or
      // receive the new account's edits.
      yield* patch(aliceRegistry, alice, "Still Alice")
      const aliceEditedEntries = yield* entryCount(aliceRegistry, alice)
      expect(aliceEditedEntries).toBeGreaterThan(1)
      const bobStillEmpty = yield* entryCount(bobRegistry, bob)
      expect(bobStillEmpty).toBe(0)

      yield* disposeRegistry(aliceRegistry)
      yield* disposeRegistry(bobRegistry)
    }),
  )

  it.live("hydrates an empty replica from the trusted directory snapshot", () =>
    Effect.gen(function* () {
      const platform = localPlatform()
      seedDirectoryCache(platform, "bob")
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
              return yield* fixtureFailure(
                "trusted directory snapshot was not hydrated",
              )
            }
            return value.value
          }),
        )
        expect(character.name).toBe("Cached name")
        const entries = yield* entryCount(registry, replica)
        expect(entries).toBe(0)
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
        seedDirectoryCache(platform, "bob", [
          {
            id: "fox",
            row: null,
            pending: false,
            awaitingCanonicalRevision: null,
          },
        ])
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
                return yield* fixtureFailure(
                  "journaled removal was resurrected from cache",
                )
              }
            }),
          )
          const entries = yield* entryCount(registry, replica)
          expect(entries).toBe(1)
        } finally {
          unmount()
          yield* disposeRegistry(registry)
        }
      }),
  )

  it.live(
    "an unobserved character releases its replica after the idle TTL",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
      const registry = AtomRegistry.make()
      const atom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
      )
      const replica = yield* waitReplica(registry, atom)

      yield* patch(registry, replica, "Local despite expiry")
      const entries = yield* entryCount(registry, replica)
      expect(entries).toBeGreaterThan(0)
      expect(replica.doc.isDestroyed).toBe(false)
      yield* disposeRegistry(registry)
    }),
  )

  it.live("a failing native key-value store fails replica initialization", () =>
    Effect.gen(function* () {
      const platform = localPlatform({ failingStorage: true })
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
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
      const atoms = makeReplicaAtoms({ platformFor: () => platform })
      const graph = atoms.preferences(aliceAccount)
      const values = graph.query(
        preferenceStoreIdFor(aliceAccount.userId),
        ReadPreferences,
      )(undefined)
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
