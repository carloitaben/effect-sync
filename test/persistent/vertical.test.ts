import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import {
  EventJournal,
  EventLogServerUnencrypted as Native,
} from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { SessionError } from "../../src/replication/projection/ProjectionErrors.ts"
import type { ProjectionDatabaseService } from "../../src/replication/browser/AccountProjection.ts"
import * as Definition from "../../src/replication/Definition.ts"
import { replayOnly } from "../../src/replication/JournalReplay.ts"
import { makeResourcePolicy } from "../../src/replication/server/ResourcePolicy.ts"
import * as ServerStore from "../../src/replication/server/ServerStore.ts"
import {
  NoteDefinition,
  NoteDescriptor,
  NoteCompaction,
  NoteProjection,
  NoteRow,
  NoteServerHandlers,
  NoteStore,
  ReadNotes,
  WriteNote,
  notePayload,
} from "./fixture.ts"
import {
  account,
  clearRows,
  inspectRows,
  normalizedError,
  openOwner,
  openReplica,
  uniqueDatabase,
} from "./harness.ts"

const note = (id: string, text: string) =>
  Schema.encodeSync(SchemaBinary.toCodec(NoteRow.payload))(
    notePayload(id, text),
  )

const noteEntry = (id: string, text: string) => ({
  event: WriteNote.name,
  primaryKey: id,
  payload: note(id, text),
})

describe("persistent vertical composition", () => {
  it.effect(
    "writes through the journal, materializes after commit, and reads rows",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("end-to-end")
        const journal = yield* EventJournal.makeMemory
        const { database: capability, scope: ownerScope } =
          yield* openOwner(database)
        const { context, space, scope } = yield* openReplica(
          journal,
          capability,
        )

        yield* space.mutate(WriteNote, notePayload("note-1", "hello"))
        expect(yield* journal.entries).toHaveLength(1)

        const rows = yield* space.query(ReadNotes, undefined)
        expect(rows.get("note-1")).toEqual({ id: "note-1", text: "hello" })
        expect(yield* inspectRows(database)).toHaveLength(1)
        // The feature's persisted surface reads durable rows without applying.
        const persisted = yield* NoteProjection.persisted.pipe(
          Effect.provide(context),
        )
        expect(persisted.map((row) => row.id)).toEqual(["note-1"])

        yield* Scope.close(scope, Exit.void)
        yield* Scope.close(ownerScope, Exit.void)
      }),
  )

  it.effect(
    "keeps durable rows across a reopen and recovers cleared rows",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("durable")
        const journal = yield* EventJournal.makeMemory
        const firstOwner = yield* openOwner(database)
        const first = yield* openReplica(journal, firstOwner.database)
        yield* first.space.mutate(WriteNote, notePayload("kept", "durable"))
        yield* Scope.close(first.scope, Exit.void)
        yield* Scope.close(firstOwner.scope, Exit.void)

        const reopened = yield* openOwner(database)
        const second = yield* openReplica(journal, reopened.database)
        const persisted = yield* second.space.query(ReadNotes, undefined)
        expect(persisted.get("kept")).toEqual({ id: "kept", text: "durable" })

        // The journal remains authority: losing derived rows is recovered by the
        // explicit local rebuild, which never deletes the durable entry.
        yield* clearRows(database)
        yield* NoteProjection.rebuild.pipe(Effect.provide(second.context))
        const rebuilt = yield* second.space.query(ReadNotes, undefined)
        expect(rebuilt.get("kept")).toEqual({ id: "kept", text: "durable" })
        expect(yield* journal.entries).toHaveLength(1)

        yield* Scope.close(second.scope, Exit.void)
        yield* Scope.close(reopened.scope, Exit.void)
      }),
  )

  it.effect(
    "a projection storage failure never rejects the committed write",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("storage-failure")
        const journal = yield* EventJournal.makeMemory
        const { database: capability, scope: ownerScope } =
          yield* openOwner(database)
        const unavailable = new SessionError({
          session: { _tag: "Failed", cause: new Error("storage offline") },
        })
        const failing: ProjectionDatabaseService = {
          ...capability,
          acquire: Effect.fail(unavailable),
          use: () => () => Effect.fail(unavailable),
        }
        const { context, space, scope } = yield* openReplica(journal, failing)

        yield* space.mutate(WriteNote, notePayload("offline", "still durable"))
        expect(yield* journal.entries).toHaveLength(1)

        const failedRead = yield* NoteProjection.all.pipe(
          Effect.provide(context),
          Effect.exit,
        )
        expect(normalizedError(failedRead)).toBe(unavailable)
        expect(
          Exit.isFailure(failedRead) &&
            failedRead.cause.reasons.some(Cause.isDieReason),
        ).toBe(false)

        const failedQuery = yield* space
          .query(ReadNotes, undefined)
          .pipe(Effect.exit)
        expect(normalizedError(failedQuery)).toBe(unavailable)
        expect(
          Exit.isFailure(failedQuery) &&
            failedQuery.cause.reasons.some(Cause.isDieReason),
        ).toBe(false)

        yield* Scope.close(scope, Exit.void)
        yield* Scope.close(ownerScope, Exit.void)
      }),
  )

  it.effect(
    "streams committed projection changes and honours replay override",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("changes")
        const journal = yield* EventJournal.makeMemory
        // A durable entry exists before the replica opens. The persistent default
        // replays nothing; `replayOnly` is an explicit vertical choice.
        yield* journal.writeMany({
          entries: [noteEntry("seed", "seeded")],
          effect: () => Effect.void,
        })
        const { database: capability, scope: ownerScope } =
          yield* openOwner(database)
        const { space, scope } = yield* openReplica(journal, capability)
        const seen = yield* Effect.sync(() => ({ count: 0 }))
        yield* Effect.forkScoped(
          space.changes.pipe(
            Stream.take(2),
            Stream.runForEach(() =>
              Effect.sync(() => {
                seen.count += 1
              }),
            ),
          ),
        )
        yield* Effect.yieldNow
        yield* space.mutate(WriteNote, notePayload("live", "written"))
        yield* Effect.yieldNow
        expect(seen.count).toBeGreaterThanOrEqual(1)
        const rows = yield* space.query(ReadNotes, undefined)
        expect(rows.get("seed")).toEqual({ id: "seed", text: "seeded" })
        expect(rows.get("live")).toEqual({ id: "live", text: "written" })
        expect(replayOnly([WriteNote.name])).toMatchObject({
          tags: [WriteNote.name],
        })

        yield* Scope.close(scope, Exit.void)
        yield* Scope.close(ownerScope, Exit.void)
      }),
  )

  it.effect(
    "registers the vertical with resource policy and server handlers",
    () =>
      Effect.gen(function* () {
        yield* Definition.checkResourceEventContracts({
          notes: { definition: NoteDefinition, descriptor: NoteDescriptor },
        })
        const policy = makeResourcePolicy(
          { notes: { descriptor: NoteDescriptor } },
          {
            notes: {
              exists: () => Effect.succeed(true),
              authorizeRead: (_publicKey, id) => Effect.succeed(id === account),
              authorizeWrite: (_publicKey, id) =>
                Effect.succeed(id === account),
            },
          },
        )
        const storeId = NoteStore.make(account)
        expect(yield* policy.exists(storeId)).toBe(true)
        expect(yield* policy.exists("unknown:alice")).toBe(false)
        expect(yield* policy.authorizeRead("public-key", storeId)).toBe(true)
        expect(
          yield* policy.authorizeWrite("public-key", storeId, [
            noteEntry("authorized", "ok"),
          ]),
        ).toBe(true)

        const server = ServerStore.layer({
          definition: NoteDefinition,
          authorizeAccess: () => Effect.void,
          authorizeRead: () => Effect.void,
          authorizeMutation: () => Effect.void,
          compaction: NoteCompaction,
        })
        yield* Effect.scoped(
          Layer.build(
            server.pipe(
              Layer.provide(NoteServerHandlers),
              Layer.provide(Native.layerStorageMemory),
            ),
          ),
        )
      }),
  )
})
