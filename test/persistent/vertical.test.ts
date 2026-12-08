import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import {
  EventJournal,
  EventLogRemote,
  EventLogServerUnencrypted as Native,
} from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import {
  ProjectionDatabase,
  makeAccountProjection,
  SessionError,
} from "../../src/replication/browser/AccountProjection.ts"
import type { AccountProjection } from "../../src/replication/browser/AccountProjection.ts"
import * as BrowserReplica from "../../src/replication/BrowserReplica.ts"
import * as Definition from "../../src/replication/Definition.ts"
import { replayOnly } from "../../src/replication/JournalReplay.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../../src/replication/ReplicaPlatform.ts"
import { makeResourcePolicy } from "../../src/replication/server/ResourcePolicy.ts"
import * as ServerStore from "../../src/replication/server/ServerStore.ts"
import {
  NoteDescriptor,
  NoteDefinition,
  NoteCompaction,
  NoteProjectionRuntime,
  NoteProjectionSchema,
  NoteProjectionTable,
  NoteProjectionVersion,
  NoteReplica,
  NoteRow,
  NoteServerHandlers,
  NoteStore,
  ReadNotes,
  WriteNote,
  fakeIndexedDb,
  uniqueDatabase,
} from "./fixture.ts"

const userId = "alice"

const platformFor = (
  journal: EventJournal.EventJournal["Service"],
): ReplicaPlatform => ({
  resolveAddress: replicaAddressForDatabase,
  journal: () => Layer.succeed(EventJournal.EventJournal, journal),
  remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
  registerIdentity: () => Effect.void,
  withIdentityLock: (_id, effect) => effect,
  persistent: KeyValueStore.layerMemory,
  session: KeyValueStore.layerMemory,
  recoveryHints: Stream.empty,
})

const openOwner = (database: string) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const owner = yield* Scope.provide(
      makeAccountProjection({
        database,
        schema: NoteProjectionSchema,
        indexedDb: fakeIndexedDb,
      }),
      scope,
    )
    return { owner, scope }
  })

const openReplica = (
  journal: EventJournal.EventJournal["Service"],
  owner: AccountProjection<typeof NoteProjectionVersion>,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      NoteReplica.layer(
        Layer.succeed(BrowserReplica.Owner, {
          userId,
          platform: platformFor(journal),
        }),
      ).pipe(
        Layer.provide(
          Layer.succeed(
            ProjectionDatabase<typeof NoteProjectionVersion>(),
            owner,
          ),
        ),
      ),
      scope,
    )
    const service = Context.get(context, BrowserReplica.Service)
    const space = yield* service.space(NoteStore.make(userId))
    return { context, space, scope }
  })

const notePayload = (id: string, text: string) =>
  NoteRow.set({ id, text }).payload

const note = (id: string, text: string) =>
  Schema.encodeSync(SchemaBinary.toCodec(NoteRow.payload))(
    notePayload(id, text),
  )

const noteEntry = (id: string, text: string) => ({
  event: WriteNote.name,
  primaryKey: id,
  payload: note(id, text),
})

const inspectRows = (database: string) =>
  Effect.gen(function* () {
    const qb = yield* NoteProjectionSchema.getQueryBuilder
    return yield* qb
      .from(NoteProjectionTable.tableName)
      .select("byNamespace")
      .equals(NoteStore.make(userId))
  }).pipe(
    Effect.provide(
      NoteProjectionSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
    ),
    Effect.orDie,
  )

const clearRows = (database: string) =>
  Effect.gen(function* () {
    const qb = yield* NoteProjectionSchema.getQueryBuilder
    yield* qb
      .from(NoteProjectionTable.tableName)
      .delete("byNamespace")
      .equals(NoteStore.make(userId))
  }).pipe(
    Effect.provide(
      NoteProjectionSchema.layer(database).pipe(Layer.provide(fakeIndexedDb)),
    ),
    Effect.orDie,
  )

describe("persistent vertical composition", () => {
  it.effect(
    "writes through the journal, materializes after commit, and reads rows",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("end-to-end")
        const journal = yield* EventJournal.makeMemory
        const { owner, scope: ownerScope } = yield* openOwner(database)
        const { space, scope } = yield* openReplica(journal, owner)

        yield* space.mutate(WriteNote, notePayload("note-1", "hello"))
        expect(yield* journal.entries).toHaveLength(1)

        const rows = yield* space.query(ReadNotes, undefined)
        expect(rows.get("note-1")).toEqual({ id: "note-1", text: "hello" })
        expect(yield* inspectRows(database)).toHaveLength(1)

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
        const first = yield* openReplica(journal, firstOwner.owner)
        yield* first.space.mutate(WriteNote, notePayload("kept", "durable"))
        yield* Scope.close(first.scope, Exit.void)
        yield* Scope.close(firstOwner.scope, Exit.void)

        const reopened = yield* openOwner(database)
        const second = yield* openReplica(journal, reopened.owner)
        const persisted = yield* second.space.query(ReadNotes, undefined)
        expect(persisted.get("kept")).toEqual({ id: "kept", text: "durable" })

        // The journal remains authority: losing derived rows is recovered by the
        // explicit local rebuild, which never deletes the durable entry.
        yield* clearRows(database)
        yield* NoteProjectionRuntime.use((runtime) => runtime.rebuild).pipe(
          Effect.provide(second.context),
        )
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
        const { owner, scope: ownerScope } = yield* openOwner(database)
        const unavailable = new SessionError({
          session: { _tag: "Failed", cause: new Error("storage offline") },
        })
        const failing: typeof owner = {
          ...owner,
          acquire: Effect.fail(unavailable),
          use: () => Effect.fail(unavailable),
        }
        const { context, space, scope } = yield* openReplica(journal, failing)

        yield* space.mutate(WriteNote, notePayload("offline", "still durable"))
        expect(yield* journal.entries).toHaveLength(1)

        const failedRead = yield* NoteProjectionRuntime.use(
          (runtime) => runtime.all,
        ).pipe(Effect.provide(context), Effect.exit)
        expect(failedRead._tag).toBe("Failure")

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
        const { owner, scope: ownerScope } = yield* openOwner(database)
        const { space, scope } = yield* openReplica(journal, owner)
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
              authorizeRead: (_publicKey, id) => Effect.succeed(id === userId),
              authorizeWrite: (_publicKey, id) => Effect.succeed(id === userId),
            },
          },
        )
        const storeId = NoteStore.make(userId)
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
