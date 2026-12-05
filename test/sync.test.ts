import { describe, expect, it } from "@effect/vitest"
import { eq } from "drizzle-orm"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as Y from "yjs"
import {
  openReplicaGeneration,
  resetReplicaGeneration,
  type LockManager,
  type ReplicaGenerationStore,
} from "../src/replication/ReplicaFence.ts"
import type { ReplicaLease } from "../src/replication/ReplicaPlatform.ts"
import { characterProjection } from "../src/server/db/schema.ts"
import { makeReplicaLeaseGuard } from "../src/sync/BrowserPlatform.ts"
import {
  characterOf,
  check,
  eventually,
  makeDevice,
  openReplica,
  prepareDatabase,
  startServer,
  tempDbFile,
  type TestServer,
} from "./harness.ts"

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

const makeGenerationDevice = (server: { current: TestServer }) =>
  Effect.gen(function* () {
    const base = yield* makeDevice(server)
    const generations = new Map<string, string>()
    // Like IndexedDB, each physical database persists independently across scopes.
    const journals = new Map<string, EventJournal.EventJournal["Service"]>()
    const locks: LockManager = {
      request: async <A>(
        _name: string,
        _options: {
          readonly mode: "shared" | "exclusive"
          readonly signal?: AbortSignal
        },
        callback: () => A | PromiseLike<A>,
      ) => callback(),
    }
    const store: ReplicaGenerationStore = {
      read: async (logicalDatabase) => generations.get(logicalDatabase),
      write: async (logicalDatabase, generation) => {
        generations.set(logicalDatabase, generation)
      },
    }
    const platform = {
      ...base.platform,
      acquireReplicaLease: (logicalDatabase: string) =>
        Effect.map(
          openReplicaGeneration(locks, store, logicalDatabase),
          (generationLease): ReplicaLease => {
            const guard = makeReplicaLeaseGuard(
              locks,
              store,
              logicalDatabase,
              generationLease,
            )
            return {
              logicalDatabase,
              database: generationLease.database,
              generation: generationLease.generation,
              guard,
              assertCurrent: guard(Effect.void),
              reset: resetReplicaGeneration(locks, store, logicalDatabase),
            }
          },
        ),
      journal: (lease: ReplicaLease) =>
        Layer.unwrap(
          Effect.map(EventJournal.makeMemory, (created) => {
            let journal = journals.get(lease.database)
            if (journal === undefined) {
              journal = created
              journals.set(lease.database, journal)
            }
            return Layer.succeed(EventJournal.EventJournal, journal)
          }),
        ),
    }
    return platform
  })

describe("sync", () => {
  it.live(
    "reopens a new generation from accepted server history without old pending writes",
    () =>
      Effect.gen(function* () {
        const { server } = yield* setup
        const platform = yield* makeGenerationDevice(server)
        const config = { userId: "alice", characterId: "fox" }
        const first = yield* openReplica(config, platform)

        yield* eventually(
          Effect.flatMap(first.sync, (sync) =>
            check(() => {
              expect(sync.connection).toBe("connected")
              expect(sync.pending).toBe(0)
            }),
          ),
        )
        yield* first.patch({ name: "Accepted by server" })
        first.doc.getText("bio").insert(0, "accepted document history")
        yield* eventually(
          Effect.flatMap(first.sync, (sync) =>
            check(() => expect(sync.pending).toBe(0)),
          ),
        )
        yield* eventually(
          check(() =>
            expect(bio(first)).toContain("accepted document history"),
          ),
        )

        yield* first.disconnect
        yield* first.patch({ name: "Old pending value" })
        first.doc.getText("bio").insert(0, "old pending document")
        yield* eventually(
          Effect.flatMap(first.docStats, (stats) =>
            check(() => expect(stats.pendingDurable).toBe(0)),
          ),
        )
        yield* eventually(
          Effect.flatMap(characterOf(first), (character) =>
            check(() => expect(character?.name).toBe("Old pending value")),
          ),
        )
        const pendingBeforeReset = yield* first.countPending
        expect(pendingBeforeReset).toBeGreaterThan(0)
        // Keep the logical remote metadata, but select an empty physical journal.
        const resetMarker = yield* first.reset
        expect(resetMarker).toBe("1")
        const resetExit = yield* Effect.exit(first.assertCurrent)
        expect(resetExit).toMatchObject({
          _tag: "Failure",
        })
        yield* first.close

        const reopened = yield* openReplica(config, platform)
        yield* reopened.connect
        yield* eventually(
          Effect.flatMap(characterOf(reopened), (character) =>
            check(() => expect(character?.name).toBe("Accepted by server")),
          ),
        )
        yield* eventually(
          check(() =>
            expect(bio(reopened)).toContain("accepted document history"),
          ),
        )
        yield* eventually(
          Effect.flatMap(reopened.sync, (sync) =>
            check(() => {
              expect(sync.connection).toBe("connected")
              expect(sync.pending).toBe(0)
            }),
          ),
        )
        expect(bio(reopened)).not.toContain("old pending document")
        const pendingAfterReopen = yield* reopened.countPending
        expect(pendingAfterReopen).toBe(0)

        const [row] = yield* server.current.db
          .select()
          .from(characterProjection)
          .where(eq(characterProjection.id, "fox"))
        expect(row?.name).toBe("Accepted by server")
        yield* reopened.close
        yield* server.current.close
      }),
  )

  it.live(
    "Character graphs isolate instances and restore offline Yjs edits",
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
          Effect.flatMap(first.diagnostics, (debug) =>
            check(() => expect(debug.remoteId).toBeDefined()),
          ),
        )
        yield* eventually(
          Effect.flatMap(first.sync, (sync) =>
            check(() => {
              expect(sync.connection).toBe("connected")
              expect(sync.pending).toBe(0)
            }),
          ),
        )

        yield* first.disconnect
        yield* first.patch({ name: "Offline fox" })
        const debug = yield* first.diagnostics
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
        expect((yield* restored.sync).wantsOnline).toBe(false)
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
        Effect.flatMap(alice.sync, (sync) =>
          check(() => expect(sync.pending).toBe(0)),
        ),
      )

      yield* alice.disconnect
      yield* alice.patch({ name: "Offline edit" })

      const pending = yield* Effect.map(alice.sync, (sync) => sync.pending)
      expect(pending).toBe(1)
      const pendingCount = yield* alice.countPending
      expect(pendingCount).toBe(1)
      yield* alice.connect
      yield* eventually(
        Effect.flatMap(alice.sync, (sync) =>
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
