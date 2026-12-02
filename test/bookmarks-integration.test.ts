import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import { BookmarkRow } from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import * as BookmarksReplica from "../src/bookmarks/BookmarksReplica.ts"
import * as Replica from "../src/replication/Replica.ts"
import type { ReplicaPlatform } from "../src/replication/ReplicaPlatform.ts"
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

const withScope = <A, E, R>(effect: Effect.Effect<A, E, R | Scope.Scope>) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const value = yield* effect.pipe(Scope.provide(scope))
    return { value, close: Scope.close(scope, Exit.void) }
  })

class BookmarkTestReplicaError extends Schema.TaggedError<
  BookmarkTestReplicaError,
  { readonly brand: unique symbol }
>()("BookmarkTestReplicaError", {
  cause: Schema.Unknown,
}) {}

const openBookmarkReplica = (userId: string, platform: ReplicaPlatform) =>
  Replica.open(BookmarksReplica.definition, userId, platform).pipe(
    Effect.mapError((cause) => new BookmarkTestReplicaError({ cause })),
  )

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
        const owner = yield* withScope(
          openBookmarkReplica("alice", ownerDevice.platform),
        )
        const otherAccount = yield* withScope(
          openBookmarkReplica("alice", otherDevice.platform),
        )
        const bob = yield* withScope(
          openBookmarkReplica("bob", bobDevice.platform),
        )

        const ownerBookmarks = Context.get(
          owner.value.context,
          BookmarksReplica.Bookmarks,
        )
        const otherBookmarks = Context.get(
          otherAccount.value.context,
          BookmarksReplica.Bookmarks,
        )
        const bobBookmarks = Context.get(
          bob.value.context,
          BookmarksReplica.Bookmarks,
        )
        yield* ownerBookmarks.set(bookmark)
        yield* eventually(
          Effect.flatMap(otherBookmarks.get(bookmarkId), (saved) =>
            check(() => expect(saved).toEqual(bookmark)),
          ),
        )
        const bobBookmark = yield* bobBookmarks.get(bookmarkId)
        expect(bobBookmark).toBeUndefined()

        const aliceStore = BookmarksDescriptor.resource.make("alice")
        const bobStore = BookmarksDescriptor.resource.make("bob")
        const aliceKey = owner.value.identity.publicKey
        expect(
          (yield* server.current.authorization
            .authorizeRead({
              publicKey: bob.value.identity.publicKey,
              storeId: aliceStore,
            })
            .pipe(Effect.result))._tag,
        ).toBe("Failure")
        expect(
          (yield* server.current.authorization
            .authorizeWrite({
              publicKey: bob.value.identity.publicKey,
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
        const reloaded = yield* withScope(
          openBookmarkReplica("alice", reloadedDevice.platform),
        )
        const reloadedBookmarks = Context.get(
          reloaded.value.context,
          BookmarksReplica.Bookmarks,
        )
        yield* eventually(
          Effect.flatMap(reloadedBookmarks.get(bookmarkId), (saved) =>
            check(() => expect(saved).toEqual(bookmark)),
          ),
        )
        const reloadedPeerDevice = yield* makeDevice(server)
        const reloadedPeer = yield* withScope(
          openBookmarkReplica("alice", reloadedPeerDevice.platform),
        )
        const reloadedPeerBookmarks = Context.get(
          reloadedPeer.value.context,
          BookmarksReplica.Bookmarks,
        )
        yield* eventually(
          Effect.flatMap(reloadedPeerBookmarks.get(bookmarkId), (saved) =>
            check(() => expect(saved).toEqual(bookmark)),
          ),
        )
        // The account owner can remove the dangling reference through EventLog too.
        yield* reloadedBookmarks.remove(bookmarkId)
        yield* eventually(
          Effect.flatMap(reloadedPeerBookmarks.get(bookmarkId), (saved) =>
            check(() => expect(saved).toBeUndefined()),
          ),
        )
        yield* reloaded.close
        yield* reloadedPeer.close
        yield* server.current.close
      }),
  )
})
