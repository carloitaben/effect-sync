import { describe, expect, it } from "@effect/vitest"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Queue from "effect/Queue"
import * as Stream from "effect/Stream"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"
import {
  characterOf,
  makeDevice,
  openReplica,
  prepareDatabase,
  startServer,
  tempDbFile,
  check,
  eventually,
} from "./harness.ts"

describe("Character replica replay serialization", () => {
  it.live("does not deadlock catch-up replay against a local row patch", () =>
    Effect.gen(function* () {
      const filename = tempDbFile()
      yield* prepareDatabase(filename)
      const server = { current: yield* startServer(filename) }
      const device = yield* makeDevice(server)
      const config = { userId: "alice", characterId: "fox" }
      const nativeJournal = yield* EventJournal.makeMemory
      const readEntered = yield* Deferred.make<void>()
      const releaseRead = yield* Deferred.make<void>()
      const localHandlerEntered = yield* Deferred.make<void>()
      const localCompleted = yield* Deferred.make<void>()
      const recoveryHints = yield* Queue.dropping<void>(1)
      let gateNextRead = false
      let signalLocalHandler = false

      const journal = EventJournal.EventJournal.of({
        ...nativeJournal,
        entries: Effect.suspend(() => {
          if (!gateNextRead) return nativeJournal.entries
          gateNextRead = false
          return Deferred.succeed(readEntered, undefined).pipe(
            Effect.andThen(Deferred.await(releaseRead)),
            Effect.andThen(nativeJournal.entries),
          )
        }),
        write: (options) =>
          nativeJournal.write({
            ...options,
            effect: (entry) =>
              Effect.suspend(() => {
                if (signalLocalHandler) {
                  signalLocalHandler = false
                  return Deferred.succeed(localHandlerEntered, undefined).pipe(
                    Effect.andThen(options.effect(entry)),
                  )
                }
                return options.effect(entry)
              }),
          }),
        writeMany: (options) =>
          nativeJournal.writeMany({
            ...options,
            effect: (entries) =>
              Effect.suspend(() => {
                if (signalLocalHandler) {
                  signalLocalHandler = false
                  return Deferred.succeed(localHandlerEntered, undefined).pipe(
                    Effect.andThen(options.effect(entries)),
                  )
                }
                return options.effect(entries)
              }),
          }),
      })
      const replayPlatform: CharacterReplica.ReplicaPlatform = {
        ...device.platform,
        journal: () => Layer.succeed(EventJournal.EventJournal, journal),
        recoveryHints: Stream.fromQueue(recoveryHints),
      }
      const replica = yield* openReplica(config, replayPlatform)
      const peerPlatform: CharacterReplica.ReplicaPlatform = {
        ...device.platform,
        journal: () => Layer.succeed(EventJournal.EventJournal, nativeJournal),
      }
      yield* eventually(
        Effect.flatMap(characterOf(replica), (character) =>
          check(() => expect(character?.name).toBe("Fox")),
        ),
      )
      const peer = yield* openReplica(config, peerPlatform)
      let interruptLocal: Effect.Effect<void> = Effect.void
      let joinLocal: Effect.Effect<void> = Effect.void

      const cleanup = Effect.gen(function* () {
        yield* Deferred.succeed(releaseRead, undefined)
        yield* interruptLocal
        yield* peer.close
        yield* replica.close
        yield* server.current.close
      })

      yield* Effect.gen(function* () {
        yield* replica.disconnect
        yield* peer.disconnect
        expect((yield* characterOf(replica))?.name).toBe("Fox")

        // A second native replica appends to the shared durable journal.
        yield* peer.patch({ name: "Peer update" })
        gateNextRead = true
        yield* Queue.offer(recoveryHints, undefined)
        yield* Deferred.await(readEntered)

        // Signal from EventJournal's native write effect immediately before
        // the local EventLog handler runs. The gated catch-up already owns the
        // runtime projection permit at this point.
        signalLocalHandler = true
        const localFiber = yield* Effect.tap(
          replica.patch({ status: "active" }),
          () => Deferred.succeed(localCompleted, undefined),
        ).pipe(Effect.forkScoped)
        interruptLocal = Fiber.interrupt(localFiber).pipe(Effect.asVoid)
        joinLocal = Fiber.join(localFiber).pipe(Effect.ignore)
        yield* Deferred.await(localHandlerEntered)
        yield* Effect.yieldNow
        const completedEarly = yield* Deferred.poll(localCompleted)
        expect(Option.isNone(completedEarly)).toBe(true)

        yield* Deferred.succeed(releaseRead, undefined)
        const completed = yield* Effect.all(
          [
            joinLocal,
            eventually(
              Effect.flatMap(characterOf(replica), (character) =>
                check(() => expect(character?.name).toBe("Peer update")),
              ),
            ),
          ],
          { concurrency: "unbounded" },
        ).pipe(Effect.timeoutOption("2 seconds"))
        expect(Option.isSome(completed)).toBe(true)
        expect((yield* characterOf(replica))?.name).toBe("Peer update")
        expect((yield* characterOf(replica))?.status).toBe("active")
      }).pipe(Effect.ensuring(cleanup))
    }),
  )
})
