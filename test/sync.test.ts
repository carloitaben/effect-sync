import { describe, expect, it } from "@effect/vitest"
import { eq } from "drizzle-orm"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Option from "effect/Option"
import * as Scope from "effect/Scope"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as Y from "yjs"
import { CharacterRow } from "../src/character/Character.ts"
import * as Replica from "../src/replication/Replica.ts"
import { characterProjection } from "../src/server/db/schema.ts"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"
import {
  check,
  eventually,
  makeDevice,
  prepareDatabase,
  startServer,
  tempDbFile,
} from "./harness.ts"

const openReplica = (
  config: CharacterReplica.ReplicaConfig,
  platform: CharacterReplica.ReplicaPlatform,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const opened = yield* Replica.open(
      CharacterReplica.definition,
      config,
      platform,
    ).pipe(Scope.provide(scope))
    const character = Context.get(
      opened.context,
      CharacterReplica.CharacterReplicaService,
    )
    return Object.assign(opened, {
      character: character.character,
      outfits: character.outfit,
      doc: character.doc,
      docStats: character.docStats,
      debug: opened.diagnostics,
      entries: opened.journal.entries,
      patch: (
        fields: Partial<import("../src/character/Character.ts").Character>,
      ) => opened.client(CharacterRow.patch(config.characterId, fields)),
      close: Scope.close(scope, Exit.void),
    })
  })

const characterOf = (replica: {
  readonly character: Effect.Effect<
    Option.Option<import("../src/character/Character.ts").Character>
  >
}) => Effect.map(replica.character, Option.getOrUndefined)

const setup = Effect.gen(function* () {
  const filename = tempDbFile()
  yield* prepareDatabase(filename)
  const server = { current: yield* startServer(filename) }
  const open = (userId: string) =>
    Effect.gen(function* () {
      const device = yield* makeDevice(server)
      const replica = yield* openReplica(
        { userId, characterId: "fox" },
        device.platform,
      )
      yield* eventually(
        Effect.flatMap(characterOf(replica), (c) =>
          check(() => expect(c?.name).toBe("Fox")),
        ),
      )
      return replica
    })
  return { server, open }
})

const bio = (r: { doc: { getText(name: string): { toJSON(): string } } }) =>
  r.doc.getText("bio").toJSON()

describe("sync", () => {
  it.live(
    "CharacterReplica definition isolates instances and restores offline Yjs edits",
    () =>
      Effect.gen(function* () {
        const { server } = yield* setup
        const deviceA = yield* makeDevice(server)
        const deviceB = yield* makeDevice(server)
        const first = yield* openReplica(
          { userId: "alice", characterId: "fox" },
          deviceA.platform,
        )
        const second = yield* openReplica(
          { userId: "alice", characterId: "fox" },
          deviceB.platform,
        )
        expect(first.context).not.toBe(second.context)
        expect(first.outfits).not.toBe(second.outfits)
        expect(first.doc).not.toBe(second.doc)
        yield* eventually(
          Effect.flatMap(characterOf(first), (value) =>
            check(() => expect(value?.name).toBe("Fox")),
          ),
        )
        yield* eventually(
          Effect.flatMap(characterOf(second), (value) =>
            check(() => expect(value?.name).toBe("Fox")),
          ),
        )
        yield* eventually(
          Effect.flatMap(SubscriptionRef.get(first.debug), (debug) =>
            check(() => expect(debug.remoteId).toBeDefined()),
          ),
        )
        yield* eventually(
          Effect.flatMap(SubscriptionRef.get(first.sync), (sync) =>
            check(() => {
              expect(sync.connection).toBe("connected")
              expect(sync.pending).toBe(0)
            }),
          ),
        )

        yield* first.disconnect
        yield* first.patch({ name: "Offline fox" })
        const debug = yield* SubscriptionRef.get(first.debug)
        expect(debug.recentEvents[0]).toMatchObject({
          source: "local",
          event: "CharacterRow.v1",
        })
        first.doc.getText("bio").insert(0, "offline document")
        expect((yield* characterOf(second))?.name).toBe("Fox")
        yield* eventually(
          Effect.flatMap(first.docStats, (stats) =>
            check(() => {
              expect(stats.persisted).toBe(1)
              expect(stats.pendingDurable).toBe(0)
            }),
          ),
        )
        yield* first.close

        const restored = yield* openReplica(
          { userId: "alice", characterId: "fox" },
          deviceA.platform,
        )
        expect((yield* SubscriptionRef.get(restored.sync)).wantsOnline).toBe(
          false,
        )
        yield* eventually(
          Effect.flatMap(characterOf(restored), (value) =>
            check(() => expect(value?.name).toBe("Offline fox")),
          ),
        )
        yield* eventually(
          check(() =>
            expect(restored.doc.getText("bio").toJSON()).toContain(
              "offline document",
            ),
          ),
        )

        yield* restored.close
        yield* second.close
        yield* server.current.close
      }),
  )

  it.live("A: online collaboration", () =>
    Effect.gen(function* () {
      const { open } = yield* setup
      const alice = yield* open("alice")
      const bob = yield* open("bob")

      yield* alice.patch({ name: "Foxy" })
      // Local-first: visible immediately, before any server round trip.
      expect((yield* characterOf(alice))?.name).toBe("Foxy")
      yield* eventually(
        Effect.flatMap(characterOf(bob), (c) =>
          check(() => expect(c?.name).toBe("Foxy")),
        ),
      )

      yield* bob.patch({ status: "active" })
      yield* eventually(
        Effect.flatMap(characterOf(alice), (c) =>
          check(() => expect(c?.status).toBe("active")),
        ),
      )
    }),
  )

  it.live("B: independent offline scalar edits both survive", () =>
    Effect.gen(function* () {
      const { open, server } = yield* setup
      const alice = yield* open("alice")
      const bob = yield* open("bob")
      yield* alice.disconnect
      yield* bob.disconnect
      yield* alice.patch({ name: "Alice's name" })
      yield* bob.patch({ species: "Bob's species" })
      const alicePending = yield* alice.countPending
      expect(alicePending).toBe(1)
      yield* alice.connect
      yield* bob.connect
      for (const r of [alice, bob]) {
        yield* eventually(
          Effect.flatMap(characterOf(r), (c) =>
            check(() =>
              expect([c?.name, c?.species]).toEqual([
                "Alice's name",
                "Bob's species",
              ]),
            ),
          ),
        )
      }
      // The server projection was written in the same transaction as the accepted events.
      const [row] = yield* server.current.db
        .select()
        .from(characterProjection)
        .where(eq(characterProjection.id, "fox"))
      expect([row?.name, row?.species]).toEqual([
        "Alice's name",
        "Bob's species",
      ])
    }),
  )

  it.live("a local edit invalidates previously acknowledged sync status", () =>
    Effect.gen(function* () {
      const { open } = yield* setup
      const alice = yield* open("alice")
      yield* eventually(
        Effect.flatMap(SubscriptionRef.get(alice.sync), (sync) =>
          check(() => expect(sync.pending).toBe(0)),
        ),
      )

      yield* alice.disconnect
      yield* alice.patch({ name: "Offline edit" })

      const pending = yield* Effect.map(
        SubscriptionRef.get(alice.sync),
        (sync) => sync.pending,
      )
      expect(pending).toBe(1)
      const pendingCount = yield* alice.countPending
      expect(pendingCount).toBe(1)
      yield* alice.connect
      yield* eventually(
        Effect.flatMap(SubscriptionRef.get(alice.sync), (sync) =>
          check(() => expect(sync.pending).toBe(0)),
        ),
      )
    }),
  )

  it.live("C: conflicting offline edits converge to the same value", () =>
    Effect.gen(function* () {
      const { open } = yield* setup
      const alice = yield* open("alice")
      const bob = yield* open("bob")
      yield* alice.disconnect
      yield* bob.disconnect
      yield* alice.patch({ name: "from Alice" })
      yield* Effect.sleep("5 millis")
      yield* bob.patch({ name: "from Bob" })
      yield* alice.connect
      yield* bob.connect
      yield* eventually(
        Effect.gen(function* () {
          const a = yield* characterOf(alice)
          const b = yield* characterOf(bob)
          yield* check(() => expect(a?.name).toBe(b?.name))
          // EventRow: the larger entry id wins; Bob wrote later on a non-skewed clock.
          yield* check(() => expect(a?.name).toBe("from Bob"))
        }),
      )
    }),
  )

  it.live("D: independent offline text edits merge", () =>
    Effect.gen(function* () {
      const { open } = yield* setup
      const alice = yield* open("alice")
      const bob = yield* open("bob")
      yield* eventually(
        check(() => expect(bio(alice)).toBe("A fox with blue eyes.")),
      )
      yield* eventually(
        check(() => expect(bio(bob)).toBe("A fox with blue eyes.")),
      )
      yield* alice.disconnect
      yield* bob.disconnect

      alice.doc.getText("bio").insert("A ".length, "small ")
      const bobText = bob.doc.getText("bio")
      const at = bobText.toJSON().indexOf("blue")
      bob.doc.transact(() => {
        bobText.delete(at, "blue".length)
        bobText.insert(at, "green")
      })

      yield* alice.connect
      yield* bob.connect
      for (const r of [alice, bob]) {
        yield* eventually(
          check(() => expect(bio(r)).toBe("A small fox with green eyes.")),
        )
      }
      // Incremental: after the seed, each edit is a small delta, not a copy of the document.
      const [seed, ...edits] = (yield* alice.entries)
        .filter((e) => e.event === "CharacterDocumentUpdated.v1")
        .sort((a, b) => EventJournal.EntryIdOrder(a.id, b.id))
      expect(seed).toBeDefined()
      expect(edits.length).toBe(2)
      const fullState = Y.encodeStateAsUpdate(alice.doc).byteLength
      for (const edit of edits)
        expect(edit.payload.byteLength).toBeLessThan(fullState / 2)
    }),
  )
})
