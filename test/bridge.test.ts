import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Scope from "effect/Scope"
import * as SubscriptionRef from "effect/SubscriptionRef"
import * as fc from "fast-check"
import * as Y from "yjs"
import * as Bridge from "../src/sync/YjsEventLogBridge.ts"
import { check, eventually } from "./harness.ts"

describe("YjsEventLogBridge", () => {
  it.live(
    "captures local updates once and never writes back applied ones (no feedback loop)",
    () =>
      Effect.gen(function* () {
        const written: Array<Uint8Array> = []
        const doc = new Y.Doc()
        const bridge = yield* Bridge.make({
          doc,
          write: (u) => Effect.sync(() => void written.push(u)),
        })

        doc.getText("bio").insert(0, "local")
        yield* eventually(check(() => expect(written.length).toBe(1)))

        // Remote update and the echo of our own write both come back through `apply`.
        const remote = new Y.Doc()
        remote.getText("bio").insert(0, "remote ")
        Bridge.applyFromLog(doc, Y.encodeStateAsUpdate(remote))
        Bridge.applyFromLog(doc, written[0]!) // duplicate of what the doc already has
        yield* Effect.sleep("20 millis")
        expect(written.length).toBe(1)
        const stats = yield* SubscriptionRef.get(bridge.stats)
        // The echo is a no-op for Yjs, so only the remote update counts as applied.
        expect(stats).toMatchObject({
          captured: 1,
          persisted: 1,
          pendingDurable: 0,
          applied: 1,
        })
        expect(doc.getText("bio").toString()).toMatch(
          /^(local)?(remote )?(local)?$/,
        )
      }).pipe(Effect.scoped),
  )

  it.live("flushes queued updates and destroys the doc on scope close", () =>
    Effect.gen(function* () {
      const written: Array<Uint8Array> = []
      const scope = yield* Scope.make()
      const doc = new Y.Doc()
      yield* Bridge.make({
        doc,
        write: (u) =>
          Effect.sleep("5 millis").pipe(
            Effect.andThen(Effect.sync(() => void written.push(u))),
          ),
      }).pipe(Scope.provide(scope))
      for (let i = 0; i < 5; i++) doc.getText("t").insert(0, String(i))
      yield* Scope.close(scope, Exit.void)
      expect(written.length).toBe(5)
      doc.getText("t").insert(0, "after close")
      expect(written.length).toBe(5)
    }),
  )

  // Scenario K (CRDT part): any delivery order, with duplicates, converges and never duplicates text.
  it("duplicate and reordered delivery converges", () => {
    const edit = fc.record({
      replica: fc.integer({ min: 0, max: 2 }),
      pos: fc.nat(),
      del: fc.nat({ max: 3 }),
      text: fc.string({ maxLength: 4 }),
    })
    fc.assert(
      fc.property(
        fc.array(edit, { maxLength: 25 }),
        fc.integer(),
        (edits, seed) => {
          const replicas = [new Y.Doc(), new Y.Doc(), new Y.Doc()]
          const updates: Array<Uint8Array> = []
          replicas.forEach((d) =>
            d.on("update", (u: Uint8Array) => updates.push(u)),
          )
          for (const e of edits) {
            const t = replicas[e.replica]!.getText("t")
            const pos = e.pos % (t.length + 1)
            t.delete(pos, Math.min(e.del, t.length - pos))
            t.insert(pos, e.text)
          }
          // Each replica's local history alone is the truth for its own edits; merge them all.
          const expected = new Y.Doc()
          for (const u of updates) Y.applyUpdate(expected, u)

          const rand = fc.sample(
            fc.shuffledSubarray([...updates, ...updates], {
              minLength: updates.length * 2,
            }),
            {
              seed,
              numRuns: 1,
            },
          )[0]!
          const target = new Y.Doc()
          for (const u of rand) Y.applyUpdate(target, u)
          expect(target.getText("t").toString()).toBe(
            expected.getText("t").toString(),
          )
        },
      ),
      { numRuns: 200 },
    )
  })
})
