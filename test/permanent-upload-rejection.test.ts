import { expect, it } from "@effect/vitest"
import { and, eq } from "drizzle-orm"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal, EventLog } from "effect/eventlog"
import * as Layer from "effect/Layer"
import {
  decodeRemoteId,
  inspectPendingEntries,
} from "../src/replication/JournalReplay.ts"
import {
  characterAccess,
  characterProjection,
} from "../src/server/db/schema.ts"
import {
  characterOf,
  check,
  eventually,
  makeDevice,
  openReplica,
  prepareDatabase,
  startServer,
  tempDbFile,
} from "./harness.ts"

it.live(
  "retains a locally visible scalar after a real upload authorization rejection",
  () =>
    Effect.gen(function* () {
      const filename = tempDbFile()
      yield* prepareDatabase(filename)
      const server = { current: yield* startServer(filename) }
      yield* Effect.addFinalizer(() => server.current.close)
      const { platform } = yield* makeDevice(server)
      const denied = yield* Deferred.make<unknown>()
      const observedPlatform = {
        ...platform,
        remote: (hooks: Parameters<typeof platform.remote>[0]) =>
          Layer.unwrap(
            Effect.map(EventLog.Registry, (registry) =>
              platform.remote(hooks).pipe(
                Layer.provide(
                  Layer.succeed(EventLog.Registry, {
                    ...registry,
                    registerRemote: (remote) =>
                      registry.registerRemote({
                        ...remote,
                        write: (options) =>
                          remote
                            .write(options)
                            .pipe(
                              Effect.tapError((error) =>
                                Deferred.succeed(denied, error),
                              ),
                            ),
                      }),
                  }),
                ),
              ),
            ),
          ),
      }

      const replica = yield* openReplica(
        { userId: "bob", characterId: "fox" },
        observedPlatform,
      )
      yield* Effect.addFinalizer(() => replica.close)
      yield* eventually(
        Effect.flatMap(characterOf(replica), (character) =>
          check(() => expect(character?.name).toBe("Fox")),
        ),
      )
      yield* replica.disconnect
      yield* replica.patch({ species: "Locally retained species" })
      yield* server.current.db
        .update(characterAccess)
        .set({ role: "viewer" })
        .where(
          and(
            eq(characterAccess.characterId, "fox"),
            eq(characterAccess.userId, "bob"),
          ),
        )

      yield* replica.connect
      const rejection = yield* Deferred.await(denied).pipe(
        Effect.timeout("5 seconds"),
      )
      expect(rejection).toBeDefined()

      const diagnostics = yield* replica.diagnostics
      expect(diagnostics.remoteId).toBeDefined()
      const remoteIdValue = diagnostics.remoteId
      if (remoteIdValue === undefined) {
        throw new Error("Expected a remote ID after upload rejection")
      }
      const remoteId = yield* decodeRemoteId(remoteIdValue)
      const journalContext = yield* Layer.build(platform.journal("fox"))
      const journal = Context.get(journalContext, EventJournal.EventJournal)
      const pending = yield* inspectPendingEntries(journal, remoteId)
      expect(pending.length).toBeGreaterThan(0)
      yield* eventually(
        Effect.flatMap(characterOf(replica), (character) =>
          check(() =>
            expect(character?.species).toBe("Locally retained species"),
          ),
        ),
      )
      const [row] = yield* server.current.db
        .select()
        .from(characterProjection)
        .where(eq(characterProjection.id, "fox"))
      expect(row?.species).not.toBe("Locally retained species")

      yield* replica.close
      const reopened = yield* openReplica(
        { userId: "bob", characterId: "fox" },
        platform,
      )
      yield* Effect.addFinalizer(() => reopened.close)
      yield* eventually(
        Effect.flatMap(characterOf(reopened), (character) =>
          check(() =>
            expect(character?.species).toBe("Locally retained species"),
          ),
        ),
      )
    }).pipe(Effect.scoped),
)
