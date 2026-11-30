import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { characterOf, check, eventually } from "./harness.ts"
import { bio, setup } from "./setup.ts"

describe("L: compaction and stale replicas", () => {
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
