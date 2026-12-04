import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { characterOf, check, eventually } from "./harness.ts"
import { bio, setup } from "./setup.ts"

describe("L: compaction and stale replicas", () => {
  it.live(
    "preserves delete-only Yjs updates through server backlog compaction",
    () =>
      Effect.gen(function* () {
        const { open } = yield* setup
        const writer = yield* open("alice")
        yield* writer.disconnect

        const bioText = writer.doc.getText("bio")
        bioText.delete(0, bioText.length)
        yield* writer.connect
        yield* eventually(
          Effect.flatMap(writer.countPending, (count) =>
            check(() => expect(count).toBe(0)),
          ),
        )

        const fresh = yield* open("bob")
        yield* eventually(check(() => expect(bio(fresh)).toBe("")))
        const documentEntries = (yield* fresh.entries).filter(
          (entry) => entry.event === "CharacterDocumentUpdated.v1",
        )
        const sourceDocumentEntries = (yield* writer.entries).filter(
          (entry) => entry.event === "CharacterDocumentUpdated.v1",
        )
        expect(sourceDocumentEntries).toHaveLength(2)
        expect(documentEntries).toHaveLength(1)
        expect(documentEntries[0]?.payload.byteLength).toBeGreaterThan(0)
      }),
  )

  it.live("keeps concurrent offline document updates during SQL catch-up", () =>
    Effect.gen(function* () {
      const { open } = yield* setup
      const alice = yield* open("alice")
      const bob = yield* open("bob")
      yield* alice.disconnect
      yield* bob.disconnect

      alice.doc.getText("bio").insert(0, "alice ")
      bob.doc.getText("bio").insert(0, "bob ")
      yield* alice.connect
      yield* eventually(
        Effect.flatMap(alice.countPending, (count) =>
          check(() => expect(count).toBe(0)),
        ),
      )
      yield* bob.connect
      yield* eventually(
        Effect.flatMap(bob.countPending, (count) =>
          check(() => expect(count).toBe(0)),
        ),
      )

      const fresh = yield* open("bob")
      yield* eventually(
        check(() => {
          expect(bio(fresh)).toContain("alice ")
          expect(bio(fresh)).toContain("bob ")
          expect(bio(fresh)).toContain("A fox with blue eyes.")
        }),
      )
    }),
  )

  it.live(
    "merges a document backlog for a fresh server-caught-up replica",
    () =>
      Effect.gen(function* () {
        const { open } = yield* setup
        const writer = yield* open("alice")
        yield* writer.disconnect

        for (let index = 0; index < 12; index++) {
          yield* writer.patch({ name: `offline ${index}` })
        }
        for (let index = 0; index < 24; index++) {
          writer.doc.getText("bio").insert(0, "x")
        }
        yield* writer.connect
        yield* eventually(
          Effect.flatMap(writer.countPending, (count) =>
            check(() => expect(count).toBe(0)),
          ),
        )

        const fresh = yield* open("bob")
        yield* eventually(
          check(() =>
            expect(bio(fresh)).toBe(`${"x".repeat(24)}A fox with blue eyes.`),
          ),
        )
        yield* eventually(
          Effect.flatMap(characterOf(fresh), (character) =>
            check(() => expect(character?.name).toBe("offline 11")),
          ),
        )
        const documentEntries = (yield* fresh.entries).filter(
          (entry) => entry.event === "CharacterDocumentUpdated.v1",
        )
        const sourceDocumentEntries = (yield* writer.entries).filter(
          (entry) => entry.event === "CharacterDocumentUpdated.v1",
        )
        expect(sourceDocumentEntries).toHaveLength(26)
        // The seeded document event is separated by row events, so it remains
        // its own run; the 24-update contiguous suffix becomes one replacement.
        expect(documentEntries).toHaveLength(2)
        const writerDocumentIds = new Set(
          sourceDocumentEntries.map((entry) => entry.idString),
        )
        expect(
          documentEntries.some(
            (entry) => !writerDocumentIds.has(entry.idString),
          ),
        ).toBe(true)
        expect(
          documentEntries.reduce(
            (total, entry) => total + entry.payload.byteLength,
            0,
          ),
        ).toBeLessThan(
          sourceDocumentEntries.reduce(
            (total, entry) => total + entry.payload.byteLength,
            0,
          ),
        )

        yield* fresh.disconnect
        writer.doc.getText("bio").insert(0, "suffix ")
        yield* eventually(
          Effect.flatMap(writer.countPending, (count) =>
            check(() => expect(count).toBe(0)),
          ),
        )
        yield* fresh.connect
        yield* eventually(
          check(() =>
            expect(bio(fresh)).toBe(
              `suffix ${"x".repeat(24)}A fox with blue eyes.`,
            ),
          ),
        )
        const afterSuffix = (yield* fresh.entries).filter(
          (entry) => entry.event === "CharacterDocumentUpdated.v1",
        )
        expect(afterSuffix).toHaveLength(3)

        yield* fresh.disconnect
        yield* fresh.connect
        const afterReconnect = (yield* fresh.entries).filter(
          (entry) => entry.event === "CharacterDocumentUpdated.v1",
        )
        expect(afterReconnect.map((entry) => entry.idString)).toEqual(
          afterSuffix.map((entry) => entry.idString),
        )
      }),
  )

  it.live(
    "EventRow compaction (server backlog + client remote batches) shrinks fresh replicas; stale ones still converge",
    () =>
      Effect.gen(function* () {
        const { open } = yield* setup
        const alice = yield* open("alice")
        const stale = yield* open("bob")
        yield* stale.disconnect

        // 30 name patches: each shadows the previous one.
        for (let i = 0; i < 30; i++) yield* alice.patch({ name: `name ${i}` })
        alice.doc.getText("bio").insert(0, "Edited. ")
        yield* eventually(
          Effect.flatMap(alice.countPending, (n) =>
            check(() => expect(n).toBe(0)),
          ),
        )

        const fresh = yield* open("bob")
        yield* eventually(
          Effect.flatMap(characterOf(fresh), (c) =>
            check(() => expect(c?.name).toBe("name 29")),
          ),
        )
        yield* eventually(
          check(() => expect(bio(fresh)).toBe("Edited. A fox with blue eyes.")),
        )
        const freshEntries = (yield* fresh.entries).length
        const aliceEntries = (yield* alice.entries).length
        // Seed (2) + 30 patches + 1 Yjs update on Alice; the fresh replica gets the
        // shadowed patches dropped from its backlog.
        expect(aliceEntries).toBe(33)
        expect(freshEntries).toBeLessThan(aliceEntries)

        yield* stale.connect
        yield* eventually(
          Effect.flatMap(characterOf(stale), (c) =>
            check(() => expect(c?.name).toBe("name 29")),
          ),
        )
        yield* eventually(
          check(() => expect(bio(stale)).toBe("Edited. A fox with blue eyes.")),
        )
      }),
  )
})
