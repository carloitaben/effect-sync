import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import * as Schema from "effect/Schema"
import { BookmarkRow, bookmarkStoreIdFor } from "../src/bookmarks/Bookmarks.ts"
import { BookmarksDescriptor } from "../src/bookmarks/BookmarksDescriptor.ts"
import { makeResourcePolicy } from "../src/replication/server/ResourcePolicy.ts"

const encode = Schema.encodeSync(SchemaBinary.toCodec(BookmarkRow.payload))
const row = BookmarkRow.set({
  characterId: "missing-or-private-character",
  createdAt: new Date(0),
})

describe("bookmark server", () => {
  it.effect("validates native payloads and primary keys", () =>
    Effect.gen(function* () {
      const valid = {
        event: BookmarkRow.tag,
        primaryKey: "missing-or-private-character",
        payload: encode(row.payload),
      }
      const validResult = yield* BookmarksDescriptor.validateEntry(
        valid,
        "alice",
      )
      const mismatchedKey = yield* BookmarksDescriptor.validateEntry(
        {
          ...valid,
          primaryKey: "wrong-key",
        },
        "alice",
      )
      const malformedPayload = yield* BookmarksDescriptor.validateEntry(
        {
          ...valid,
          payload: new Uint8Array(),
        },
        "alice",
      )
      const unknownTag = yield* BookmarksDescriptor.validateEntry(
        {
          ...valid,
          event: "Other.v1",
        },
        "alice",
      )
      expect(validResult).toBe(true)
      expect(mismatchedKey).toBe(false)
      expect(malformedPayload).toBe(false)
      expect(unknownTag).toBe(false)
    }),
  )

  it.effect("isolates accounts without consulting character existence", () =>
    Effect.gen(function* () {
      const authorizeAccount = (key: string, userId: string) =>
        Effect.succeed(key === `device:${userId}`)
      const registry = makeResourcePolicy(
        { bookmarks: { descriptor: BookmarksDescriptor } },
        {
          bookmarks: {
            exists: () => Effect.succeed(true),
            authorizeRead: authorizeAccount,
            authorizeWrite: authorizeAccount,
          },
        },
      )
      const storeId = bookmarkStoreIdFor("alice")
      const storeExists = yield* registry.exists(storeId)
      const ownerRead = yield* registry.authorizeRead("device:alice", storeId)
      const otherRead = yield* registry.authorizeRead("device:bob", storeId)
      const ownerWrite = yield* registry.authorizeWrite(
        "device:alice",
        storeId,
        [
          {
            event: BookmarkRow.tag,
            primaryKey: "missing-or-private-character",
            payload: encode(row.payload),
          },
        ],
      )
      const unknownStore = yield* registry.exists("unknown-store:alice")
      expect(storeExists).toBe(true)
      expect(ownerRead).toBe(true)
      expect(otherRead).toBe(false)
      expect(ownerWrite).toBe(true)
      expect(unknownStore).toBe(false)
    }),
  )
})
