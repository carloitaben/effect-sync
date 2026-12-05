import { describe, expect, it } from "@effect/vitest"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import type { EventLog } from "effect/eventlog"
import { characterOf, check, eventually, startServer } from "./harness.ts"
import { bio, setup } from "./setup.ts"

class OfflinePlatformError extends Data.TaggedError("OfflinePlatformError") {}

describe("resilience", () => {
  it.live("F: offline edits survive a reload and sync after reconnecting", () =>
    Effect.gen(function* () {
      const { open, newDevice } = yield* setup
      const device = yield* newDevice()
      const alice = yield* open("alice", device)
      const bob = yield* open("bob")
      yield* eventually(
        check(() => expect(bio(alice)).toBe("A fox with blue eyes.")),
      )

      yield* alice.disconnect
      yield* alice.patch({ name: "Reloaded name" })
      alice.doc.getText("bio").insert(0, "Persisted ")
      // The Y.Doc changed in memory at once; wait until the bridge made it durable.
      yield* eventually(
        Effect.flatMap(alice.docStats, (s) =>
          check(() => expect(s.pendingDurable).toBe(0)),
        ),
      )
      yield* alice.close // "reload"

      const reloaded = yield* open("alice", device)
      // Still offline (the toggle survives the reload), state rebuilt from the journal.
      expect((yield* characterOf(reloaded))?.name).toBe("Reloaded name")
      expect(bio(reloaded)).toBe("Persisted A fox with blue eyes.")
      const pending = yield* reloaded.countPending
      expect(pending).toBe(2)

      yield* reloaded.connect
      yield* eventually(
        Effect.flatMap(characterOf(bob), (c) =>
          check(() => expect(c?.name).toBe("Reloaded name")),
        ),
      )
      yield* eventually(
        check(() => expect(bio(bob)).toBe("Persisted A fox with blue eyes.")),
      )
    }),
  )

  it.live("G: a fresh replica reconstructs scalars and the CRDT document", () =>
    Effect.gen(function* () {
      const { open } = yield* setup
      const alice = yield* open("alice")
      const bob = yield* open("bob")
      yield* alice.patch({ name: "A" })
      yield* bob.patch({ species: "B", status: "retired" })
      alice.doc.getText("bio").insert(0, "1 ")
      bob.doc.getText("backstory").insert(0, "Long ago...")
      yield* eventually(
        check(() => expect(bio(bob)).toBe("1 A fox with blue eyes.")),
      )
      yield* eventually(
        check(() =>
          expect(alice.doc.getText("backstory").toJSON()).toBe("Long ago..."),
        ),
      )

      const fresh = yield* open("bob") // new device, empty journal
      yield* eventually(
        Effect.flatMap(characterOf(fresh), (c) =>
          check(() =>
            expect([c?.name, c?.species, c?.status]).toEqual([
              "A",
              "B",
              "retired",
            ]),
          ),
        ),
      )
      yield* eventually(
        check(() => expect(bio(fresh)).toBe("1 A fox with blue eyes.")),
      )
      expect(fresh.doc.getText("backstory").toJSON()).toBe("Long ago...")
    }),
  )

  it.live(
    "J: accepted edits survive a server restart; old and fresh clients resync",
    () =>
      Effect.gen(function* () {
        const { open, server } = yield* setup
        const alice = yield* open("alice")
        yield* alice.patch({ name: "Before restart" })
        yield* eventually(
          Effect.flatMap(alice.countPending, (n) =>
            check(() => expect(n).toBe(0)),
          ),
        )

        yield* alice.disconnect
        yield* server.current.close
        server.current = yield* startServer(server.current.filename)
        yield* alice.connect

        const fresh = yield* open("bob")
        yield* eventually(
          Effect.flatMap(characterOf(fresh), (c) =>
            check(() => expect(c?.name).toBe("Before restart")),
          ),
        )
        yield* fresh.patch({ species: "After restart" })
        yield* eventually(
          Effect.flatMap(characterOf(alice), (c) =>
            check(() => expect(c?.species).toBe("After restart")),
          ),
        )
      }),
  )
})

describe("startup while the server is unreachable", () => {
  it.live("a failed identity registration is retried, not remembered", () =>
    Effect.gen(function* () {
      const { open, newDevice } = yield* setup
      const device = yield* newDevice()
      let failures = 2
      const flaky = {
        ...device,
        platform: {
          ...device.platform,
          registerIdentity: (
            userId: string,
            identity: EventLog.Identity["Service"],
          ) =>
            failures-- > 0
              ? Effect.fail(new OfflinePlatformError())
              : // Native platform contract has an unknown error channel; propagate it unchanged.
                // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- test intentionally simulates an arbitrary native failure
                device.platform.registerIdentity(userId, identity),
        },
      }
      const alice = yield* open("alice", flaky)
      yield* alice.patch({ name: "after flaky start" })
      const bob = yield* open("bob")
      yield* eventually(
        Effect.flatMap(characterOf(bob), (c) =>
          check(() => expect(c?.name).toBe("after flaky start")),
        ),
        15_000,
      )
    }),
  )
})
