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
        expect(doc.getText("bio").toJSON()).toMatch(
          /^(local)?(remote )?(local)?$/,
        )
      }).pipe(Effect.scoped),
  )

  it.live("bounds close and exposes updates that could not be saved", () =>
    Effect.gen(function* () {
      const scope = yield* Scope.make()
      const doc = new Y.Doc()
      let failedWrites = 0
      const bridge = yield* Bridge.make({
        doc,
        write: () =>
          Effect.sync(() => failedWrites++).pipe(
            Effect.andThen(Effect.fail("disk full")),
          ),
      }).pipe(Scope.provide(scope))
      doc.getText("t").insert(0, "unsaved")
      yield* eventually(check(() => expect(failedWrites).toBeGreaterThan(0)))
      const beforeClose = yield* SubscriptionRef.get(bridge.stats)
      expect(beforeClose.persistenceError).toBe("disk full")
      expect(beforeClose.pendingDurable).toBe(1)
      yield* Scope.close(scope, Exit.void)
      const state = yield* SubscriptionRef.get(bridge.stats)
      expect(state.pendingDurable).toBe(1)
      expect(state.persistenceError).toContain("disk full")
      expect(doc.isDestroyed).toBe(true)
    }),
  )

  it.live(
    "interrupts a pending write and flushes before destroying the doc",
    () =>
      Effect.gen(function* () {
        const scope = yield* Scope.make()
        const doc = new Y.Doc()
        let interrupted = false
        const bridge = yield* Bridge.make({
          doc,
          write: () =>
            Effect.never.pipe(
              Effect.onInterrupt(() => Effect.sync(() => (interrupted = true))),
            ),
        }).pipe(Scope.provide(scope))
        doc.getText("t").insert(0, "pending")
        yield* eventually(
          Effect.gen(function* () {
            const stats = yield* SubscriptionRef.get(bridge.stats)
            yield* Effect.try(() => expect(stats.pendingDurable).toBe(1))
          }),
        )
        yield* Scope.close(scope, Exit.void)
        expect(interrupted).toBe(true)
        expect(doc.isDestroyed).toBe(true)
        const stats = yield* SubscriptionRef.get(bridge.stats)
        expect(stats).toMatchObject({
          persisted: 0,
          pendingDurable: 1,
        })
      }),
  )

  it.live(
    "flushes both the interrupted write and the queued update on close",
    () =>
      Effect.gen(function* () {
        const scope = yield* Scope.make()
        const doc = new Y.Doc()
        const written: Array<Uint8Array> = []
        let writing = false
        let interrupted = false
        const bridge = yield* Bridge.make({
          doc,
          write: (update) =>
            Effect.suspend(() =>
              writing
                ? Effect.sync(() => void written.push(update))
                : Effect.sync(() => {
                    writing = true
                  }).pipe(
                    Effect.andThen(Effect.never),
                    Effect.onInterrupt(() =>
                      Effect.sync(() => {
                        interrupted = true
                      }),
                    ),
                  ),
            ),
        }).pipe(Scope.provide(scope))

        doc.getText("t").insert(0, "a")
        yield* eventually(check(() => expect(writing).toBe(true)))
        doc.getText("t").insert(1, "b")
        expect((yield* SubscriptionRef.get(bridge.stats)).pendingDurable).toBe(
          2,
        )

        yield* Scope.close(scope, Exit.void)

        expect(interrupted).toBe(true)
        expect(written).toHaveLength(2)
        const durable = new Y.Doc()
        for (const update of written) Y.applyUpdate(durable, update)
        expect(durable.getText("t").toJSON()).toBe("ab")
        expect(doc.isDestroyed).toBe(true)
        const stats = yield* SubscriptionRef.get(bridge.stats)
        expect(stats).toMatchObject({
          persisted: 2,
          pendingDurable: 0,
        })
      }),
  )

  it.live("exposes writer defects and preserves the unsaved update", () =>
    Effect.gen(function* () {
      const scope = yield* Scope.make()
      const doc = new Y.Doc()
      const bridge = yield* Bridge.make({
        doc,
        write: () => Effect.die("unexpected writer defect"),
      }).pipe(Scope.provide(scope))
      doc.getText("t").insert(0, "still in memory")
      yield* eventually(
        Effect.gen(function* () {
          const stats = yield* SubscriptionRef.get(bridge.stats)
          yield* Effect.try(() =>
            expect(stats.persistenceError).toContain(
              "unexpected writer defect",
            ),
          )
        }),
      )
      expect((yield* SubscriptionRef.get(bridge.stats)).pendingDurable).toBe(1)
      yield* Scope.close(scope, Exit.void)
    }),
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

  it.live(
    "does not flush an update again after its success is acknowledged",
    () =>
      Effect.gen(function* () {
        const written: Array<Uint8Array> = []
        const scope = yield* Scope.make()
        const doc = new Y.Doc()
        const bridge = yield* Bridge.make({
          doc,
          write: (update) => Effect.sync(() => void written.push(update)),
        }).pipe(Scope.provide(scope))

        doc.getText("t").insert(0, "durable")
        yield* eventually(
          Effect.gen(function* () {
            const stats = yield* SubscriptionRef.get(bridge.stats)
            yield* Effect.try(() => expect(stats.persisted).toBe(1))
          }),
        )
        yield* Scope.close(scope, Exit.void)

        expect(written).toHaveLength(1)
        const stats = yield* SubscriptionRef.get(bridge.stats)
        expect(stats).toMatchObject({
          persisted: 1,
          pendingDurable: 0,
        })
      }),
  )

  it.live(
    "retains failed updates in order and retries without another edit",
    () =>
      Effect.gen(function* () {
        let recovered = false
        let attempts = 0
        const written: Array<Uint8Array> = []
        const scope = yield* Scope.make()
        const doc = new Y.Doc()
        const bridge = yield* Bridge.make({
          doc,
          write: (update) =>
            Effect.suspend(() => {
              attempts++
              return recovered
                ? Effect.sync(() => void written.push(update))
                : Effect.fail("storage unavailable")
            }),
        }).pipe(Scope.provide(scope))

        doc.getText("t").insert(0, "first")
        yield* eventually(check(() => expect(attempts).toBe(6)))
        expect(
          (yield* SubscriptionRef.get(bridge.stats)).persistenceError,
        ).toBe("storage unavailable")
        doc.getText("t").insert(5, " second")
        expect((yield* SubscriptionRef.get(bridge.stats)).pendingDurable).toBe(
          2,
        )
        recovered = true
        yield* eventually(check(() => expect(written).toHaveLength(2)))
        yield* Scope.close(scope, Exit.void)
        expect(written).toHaveLength(2)
        const durable = new Y.Doc()
        for (const update of written) Y.applyUpdate(durable, update)
        expect(durable.getText("t").toJSON()).toBe("first second")
        expect(attempts).toBe(8)
        const stats = yield* SubscriptionRef.get(bridge.stats)
        expect(stats).toMatchObject({
          captured: 2,
          persisted: 2,
          pendingDurable: 0,
          persistenceError: undefined,
        })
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
          expect(target.getText("t").toJSON()).toBe(
            expected.getText("t").toJSON(),
          )
        },
      ),
      { numRuns: 200 },
    )
  })
})
