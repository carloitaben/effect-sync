import { IndexedDb } from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import { AtomRegistry } from "effect/reactivity"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import * as Schema from "effect/Schema"
import { IDBFactory, IDBKeyRange } from "fake-indexeddb"
import {
  BookmarkRow,
  ReadBookmarks,
  WriteBookmark,
} from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BookmarksReplica from "../src/bookmarks/BookmarksReplica.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import * as Replica from "../src/replication/Replica.ts"
import * as ReplicaAtom from "../src/replication/ReplicaAtom.ts"
import type { ReplicaPlatform } from "../src/replication/ReplicaPlatform.ts"
import { layer as accountProjectionLayer } from "../src/sync/AccountProjection.ts"
import { makeJournalHintPoster } from "../src/sync/JournalHints.ts"
import {
  check,
  eventually,
  makeDevice,
  prepareDatabase,
  startServer,
  tempDbFile,
} from "./harness.ts"

const bookmarkId = "does-not-exist-or-is-not-accessible"
const bookmark = { characterId: bookmarkId, createdAt: new Date(0) }
const bookmarkPayload = Schema.encodeSync(
  SchemaBinary.toCodec(BookmarkRow.payload),
)(BookmarkRow.set(bookmark).payload)

/**
 * One device's persistent projection owner. A fresh native IndexedDB factory
 * per device keeps independently journaled test devices from sharing derived
 * rows, matching separate browser profiles instead of one global fake.
 */
const deviceProjection = (label: string) =>
  accountProjectionLayer({
    database: `bookmarks-integration:${label}`,
    indexedDb: Layer.succeed(
      IndexedDb.IndexedDb,
      IndexedDb.make({ indexedDB: new IDBFactory(), IDBKeyRange }),
    ),
  })

/**
 * The production journal decorates both local writes and remote imports with a
 * content-free hint, which is what wakes a projection in another tab/device.
 * Mirror that here so server-driven sync is exercised through the real hint
 * loop instead of by manually calling a projection.
 */
const withJournalHints = (platform: ReplicaPlatform): ReplicaPlatform => ({
  ...platform,
  journal: (database) =>
    Layer.effect(
      EventJournal.EventJournal,
      Effect.gen(function* () {
        const post = yield* makeJournalHintPoster(database)
        const journal = yield* EventJournal.EventJournal
        return EventJournal.EventJournal.of({
          ...journal,
          writeMany: (options) =>
            journal.writeMany(options).pipe(Effect.tap(() => post)),
          writeFromRemote: (options) =>
            journal.writeFromRemote(options).pipe(Effect.tap(() => post)),
        })
      }),
    ).pipe(Layer.provide(platform.journal(database))),
})

const openBookmarkReplica = (userId: string, basePlatform: ReplicaPlatform) =>
  Effect.gen(function* () {
    const platform = withJournalHints(basePlatform)
    const graph = ReplicaAtom.make(
      BookmarksReplica.layer(
        Layer.succeed(BrowserReplica.Owner, { userId, platform }),
        {
          // The Node device journal is durable in memory; production's default
          // is the browser IndexedDB journal without the discard side effect.
          journal: platform.journal,
        },
      ).pipe(
        Layer.provide(deviceProjection(`${userId}:${crypto.randomUUID()}`)),
      ),
    )
    const space = BookmarksDescriptor.resource.make(userId)
    const rows = graph.query(space, ReadBookmarks)(undefined)
    const write = graph.mutation(space, WriteBookmark)
    const registry = AtomRegistry.make()
    const close = Effect.sync(() => registry.dispose())
    yield* Effect.addFinalizer(() => close)
    registry.mount(rows)
    const expectRows = (expected: ReadonlyArray<typeof bookmark>) =>
      eventually(
        check(() =>
          expect(registry.get(rows)).toMatchObject({
            _tag: "Success",
            value: new Map(
              expected.map((bookmark) => [bookmark.characterId, bookmark]),
            ),
          }),
        ),
      )
    yield* eventually(
      check(() => expect(AsyncResult.isSuccess(registry.get(rows))).toBe(true)),
    )
    const identity = yield* KeyValueStore.KeyValueStore.use((storage) =>
      Replica.readExistingIdentity(
        storage,
        `bookmarks-eventlog-identity:${userId}`,
      ),
    ).pipe(Effect.provide(platform.persistent))
    if (identity === undefined)
      return yield* Effect.die("Missing bookmark identity")
    const { database } = platform.resolveAddress(
      BookmarksDescriptor.resource.journalDatabase(userId),
    )
    const entries = EventJournal.EventJournal.use(
      (journal) => journal.entries,
    ).pipe(
      // The test platform widens journal acquisition failure to unknown.
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context
      Effect.provide(platform.journal(database)),
      Effect.orDie,
    )
    return {
      publicKey: identity.publicKey,
      entries,
      expectRows,
      write: (payload: typeof BookmarkRow.payload.Type) =>
        Effect.sync(() => registry.set(write, payload)),
      close,
    }
  })

describe("Bookmark EventLog integration", () => {
  it.live(
    "persists remotely, synchronizes, reloads, and remains account-private",
    () =>
      Effect.gen(function* () {
        const filename = tempDbFile()
        yield* prepareDatabase(filename)
        const server = { current: yield* startServer(filename) }
        const ownerDevice = yield* makeDevice(server)
        const otherDevice = yield* makeDevice(server)
        const bobDevice = yield* makeDevice(server)
        const owner = yield* openBookmarkReplica("alice", ownerDevice.platform)
        const otherAccount = yield* openBookmarkReplica(
          "alice",
          otherDevice.platform,
        )
        const bob = yield* openBookmarkReplica("bob", bobDevice.platform)
        yield* owner.write(BookmarkRow.set(bookmark).payload)
        yield* owner.expectRows([bookmark])
        yield* otherAccount.expectRows([bookmark])
        yield* bob.expectRows([])
        const ownerEntries = yield* owner.entries
        expect(ownerEntries).toMatchObject([
          { event: BookmarkRow.tag, primaryKey: bookmarkId },
        ])

        const aliceStore = BookmarksDescriptor.resource.make("alice")
        const bobStore = BookmarksDescriptor.resource.make("bob")
        const aliceKey = owner.publicKey
        expect(
          (yield* server.current.authorization
            .authorizeRead({
              publicKey: bob.publicKey,
              storeId: aliceStore,
            })
            .pipe(Effect.result))._tag,
        ).toBe("Failure")
        expect(
          (yield* server.current.authorization
            .authorizeWrite({
              publicKey: bob.publicKey,
              storeId: aliceStore,
              entries: [],
            })
            .pipe(Effect.result))._tag,
        ).toBe("Failure")
        expect(
          (yield* server.current.authorization
            .authorizeRead({
              publicKey: aliceKey,
              storeId: aliceStore,
            })
            .pipe(Effect.result))._tag,
        ).toBe("Success")
        const ownerWrite = yield* server.current.authorization
          .authorizeWrite({
            publicKey: aliceKey,
            storeId: aliceStore,
            entries: [
              new EventJournal.Entry({
                id: EventJournal.makeEntryIdUnsafe(),
                event: BookmarkRow.tag,
                primaryKey: bookmarkId,
                payload: bookmarkPayload,
              }),
            ],
          })
          .pipe(Effect.result)
        expect(ownerWrite._tag).toBe("Success")
        const bobStoreExists = yield* server.current.storeMapping.hasStore({
          publicKey: aliceKey,
          storeId: bobStore,
        })
        expect(bobStoreExists).toBe(true)
        const missingAccountStoreExists =
          yield* server.current.storeMapping.hasStore({
            publicKey: aliceKey,
            storeId: BookmarksDescriptor.resource.make("not-a-user"),
          })
        expect(missingAccountStoreExists).toBe(false)

        // The reference is intentionally accepted despite having no character row.
        yield* owner.close
        yield* otherAccount.close
        yield* bob.close
        yield* server.current.close

        // Restarting the SQL-backed server and opening a fresh client journal replays
        // its durable EventLog history.
        server.current = yield* startServer(filename)
        const reloadedDevice = yield* makeDevice(server)
        const reloaded = yield* openBookmarkReplica(
          "alice",
          reloadedDevice.platform,
        )
        yield* reloaded.expectRows([bookmark])
        const reloadedPeerDevice = yield* makeDevice(server)
        const reloadedPeer = yield* openBookmarkReplica(
          "alice",
          reloadedPeerDevice.platform,
        )
        yield* reloadedPeer.expectRows([bookmark])
        // The account owner can remove the dangling reference through EventLog too.
        yield* reloaded.write(BookmarkRow.remove(bookmarkId).payload)
        yield* reloaded.expectRows([])
        yield* reloadedPeer.expectRows([])
        yield* reloaded.close
        yield* reloadedPeer.close
        // Reopen the same device journal and rebuild its projection from the
        // original set/remove events and native compactor.
        const replayed = yield* openBookmarkReplica(
          "alice",
          reloadedPeerDevice.platform,
        )
        yield* replayed.expectRows([])
        const replayedEntries = yield* replayed.entries
        expect(replayedEntries).toHaveLength(2)
        expect(replayed.publicKey).toBe(reloadedPeer.publicKey)
        yield* replayed.close
        yield* server.current.close
      }),
  )
})
