import { IndexedDbDatabase, IndexedDbTable } from "@effect/platform-browser"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as SchemaBinary from "effect/encoding/SchemaBinary"
import { EventJournal } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import { AppProjectionSchema } from "../../src/app/AppDatabase.ts"
import {
  BookmarkProjection,
  BookmarkProjectionTable,
} from "../../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "../../src/bookmarks/Bookmarks.ts"
import { PreferenceProjection } from "../../src/preferences/PreferenceProjection.ts"
import {
  PreferenceStore,
  UserPreferenceAssignment,
} from "../../src/preferences/Preferences.ts"
import { ProjectionDatabase } from "../../src/replication/browser/AccountProjection.ts"
import * as Projection from "../../src/replication/projection/Projection.ts"
import { ProjectionReadError } from "../../src/replication/projection/ProjectionReadError.ts"
import {
  ProjectionControlVersion,
  ProjectionMetaTable,
  ProjectionProgressTable,
  projectionVersion,
} from "../../src/replication/projection/ProjectionSchema.ts"
import {
  NoteProjection,
  NoteProjectionTable,
  NoteStore,
  ReadNotes,
  notePayload,
  WriteNote,
} from "./fixture.ts"
import {
  NoteProjectionSchema,
  account,
  normalizedError,
  openOwner,
  openReplica,
  openWithSchema,
  platformFor,
  uniqueDatabase,
  withSchema,
} from "./harness.ts"

const namespace = String(NoteStore.make(account))

const ControlOnlySchema = IndexedDbDatabase.make(
  ProjectionControlVersion,
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(ProjectionMetaTable.tableName)
      yield* api.createObjectStore(ProjectionProgressTable.tableName)
      yield* api.createIndex(ProjectionProgressTable.tableName, "byNamespace")
    }),
)

const encodeBookmark = Schema.encodeSync(
  SchemaBinary.toCodec(BookmarkRow.payload),
)
const encodePreference = Schema.encodeSync(
  SchemaBinary.toCodec(UserPreferenceAssignment.payload),
)
const bookmarkCreatedAt = new Date("2020-01-01T00:00:00.000Z")

describe("checked projection database", () => {
  it.effect(
    "a missing requested table fails before the callback and writes no controls",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("missing")
        const journal = yield* EventJournal.makeMemory
        const readProgress = () =>
          withSchema(database, ControlOnlySchema, (qb) =>
            qb
              .from(ProjectionProgressTable.tableName)
              .select("byNamespace")
              .equals(namespace),
          )
        const readMeta = () =>
          withSchema(database, ControlOnlySchema, (qb) =>
            qb.from(ProjectionMetaTable.tableName).select().equals(namespace),
          )
        const owner = yield* openWithSchema(database, ControlOnlySchema)
        const replica = yield* openReplica(journal, owner.database)

        // Journal-first durability is untouched by a derived-store mismatch.
        yield* replica.space.mutate(
          WriteNote,
          notePayload("missing", "durable"),
        )
        expect(yield* journal.entries).toHaveLength(1)

        let callbackRan = false
        const checked = yield* owner.database
          .use(Projection.version(NoteProjectionTable))(() =>
            Effect.sync(() => {
              callbackRan = true
              return "ran"
            }),
          )
          .pipe(Effect.exit)
        expect(normalizedError(checked)).toMatchObject({
          _tag: "ProjectionDatabaseMismatch",
          table: NoteProjectionTable.tableName,
          reason: "missing-table",
        })
        expect(callbackRan).toBe(false)

        const failed = yield* NoteProjection.all.pipe(
          Effect.provide(replica.context),
          Effect.exit,
        )
        expect(normalizedError(failed)).toMatchObject({
          _tag: "ProjectionDatabaseMismatch",
          reason: "missing-table",
        })
        // The ordinary query surfaces the original typed failure with no
        // defect, never healthy empty rows.
        const failedQuery = yield* replica.space
          .query(ReadNotes, undefined)
          .pipe(Effect.exit)
        const typedQueryError = normalizedError(failedQuery)
        expect(typedQueryError).toMatchObject({
          _tag: "ProjectionDatabaseMismatch",
          table: NoteProjectionTable.tableName,
          reason: "missing-table",
        })
        expect(Schema.is(ProjectionReadError)(typedQueryError)).toBe(true)
        expect(
          Exit.isFailure(failedQuery) &&
            failedQuery.cause.reasons.some(Cause.isDieReason),
        ).toBe(false)

        // No progress or meta row may be written to the incompatible database.
        expect(yield* readProgress()).toEqual([])
        expect(yield* readMeta()).toEqual([])

        yield* Scope.close(replica.scope, Exit.void)
        yield* Scope.close(owner.scope, Exit.void)
      }),
  )

  it.effect(
    "a same-name different-schema table fails before the callback and writes nothing",
    () =>
      Effect.gen(function* () {
        const database = uniqueDatabase("imposter")
        const journal = yield* EventJournal.makeMemory
        const ImposterTable = IndexedDbTable.make({
          name: NoteProjectionTable.tableName,
          schema: Schema.Struct({
            namespace: Schema.String,
            id: Schema.NonEmptyString,
            text: Schema.String,
            extra: Schema.String,
          }),
          keyPath: ["namespace", "id"],
          indexes: { byNamespace: "namespace" },
        })
        const ImposterVersion = projectionVersion(ImposterTable)
        const ImposterSchema = IndexedDbDatabase.make(ImposterVersion, (api) =>
          Effect.gen(function* () {
            yield* api.createObjectStore(ImposterTable.tableName)
            yield* api.createIndex(ImposterTable.tableName, "byNamespace")
            yield* api.createObjectStore(ProjectionProgressTable.tableName)
            yield* api.createIndex(
              ProjectionProgressTable.tableName,
              "byNamespace",
            )
            yield* api.createObjectStore(ProjectionMetaTable.tableName)
          }),
        )
        const readImposter = () =>
          withSchema(database, ImposterSchema, (qb) =>
            qb
              .from(ImposterTable.tableName)
              .select("byNamespace")
              .equals(namespace),
          )
        const readProgress = () =>
          withSchema(database, ImposterSchema, (qb) =>
            qb
              .from(ProjectionProgressTable.tableName)
              .select("byNamespace")
              .equals(namespace),
          )
        const readMeta = () =>
          withSchema(database, ImposterSchema, (qb) =>
            qb.from(ProjectionMetaTable.tableName).select().equals(namespace),
          )
        const owner = yield* openWithSchema(database, ImposterSchema)
        const replica = yield* openReplica(journal, owner.database)

        yield* replica.space.mutate(
          WriteNote,
          notePayload("imposter", "durable"),
        )
        expect(yield* journal.entries).toHaveLength(1)

        let callbackRan = false
        const checked = yield* owner.database
          .use(Projection.version(NoteProjectionTable))(() =>
            Effect.sync(() => {
              callbackRan = true
            }),
          )
          .pipe(Effect.exit)
        expect(normalizedError(checked)).toMatchObject({
          _tag: "ProjectionDatabaseMismatch",
          table: NoteProjectionTable.tableName,
          reason: "table-schema",
        })
        expect(callbackRan).toBe(false)

        const failed = yield* NoteProjection.all.pipe(
          Effect.provide(replica.context),
          Effect.exit,
        )
        expect(normalizedError(failed)).toMatchObject({
          _tag: "ProjectionDatabaseMismatch",
          reason: "table-schema",
        })

        const failedQuery = yield* replica.space
          .query(ReadNotes, undefined)
          .pipe(Effect.exit)
        const typedQueryError = normalizedError(failedQuery)
        expect(typedQueryError).toMatchObject({
          _tag: "ProjectionDatabaseMismatch",
          table: NoteProjectionTable.tableName,
          reason: "table-schema",
        })
        expect(Schema.is(ProjectionReadError)(typedQueryError)).toBe(true)
        expect(
          Exit.isFailure(failedQuery) &&
            failedQuery.cause.reasons.some(Cause.isDieReason),
        ).toBe(false)

        expect(yield* readImposter()).toEqual([])
        expect(yield* readProgress()).toEqual([])
        expect(yield* readMeta()).toEqual([])

        yield* Scope.close(replica.scope, Exit.void)
        yield* Scope.close(owner.scope, Exit.void)
      }),
  )

  it.effect(
    "an application-sized owner accepts narrow bookmark and preference subsets",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const database = uniqueDatabase("app-like")
          const journal = yield* EventJournal.makeMemory
          // The real application database declares every vertical. A narrow
          // bookmark/preference request must still be accepted by this owner.
          const owner = yield* openWithSchema(database, AppProjectionSchema)

          yield* journal.writeMany({
            entries: [
              {
                event: BookmarkRow.tag,
                primaryKey: "fox",
                payload: encodeBookmark(
                  BookmarkRow.set({
                    characterId: "fox",
                    createdAt: bookmarkCreatedAt,
                  }).payload,
                ),
              },
              {
                event: UserPreferenceAssignment.tag,
                primaryKey: "showMatureContent",
                payload: encodePreference(
                  UserPreferenceAssignment.set({
                    setting: "showMatureContent",
                    value: true,
                  }).payload,
                ),
              },
            ],
            effect: () => Effect.void,
          })

          const bookmarks = yield* BookmarkProjection.build({
            database: owner.database,
            platform: platformFor(journal),
            journalDatabase: BookmarkStore.journalDatabase(account),
            storeId: BookmarkStore.make(account),
            binding: { parse: BookmarkStore.parse, resourceKey: account },
          })
          const preferences = yield* PreferenceProjection.build({
            database: owner.database,
            platform: platformFor(journal),
            journalDatabase: PreferenceStore.journalDatabase(account),
            storeId: PreferenceStore.make(account),
            binding: { parse: PreferenceStore.parse, resourceKey: account },
          })

          expect((yield* bookmarks.all).map((row) => row.characterId)).toEqual([
            "fox",
          ])
          expect((yield* preferences.all).map((row) => row.setting)).toEqual([
            "showMatureContent",
          ])

          // The checked capability still yields the plain native query builder.
          const native = yield* owner.database.use(
            Projection.version(BookmarkProjectionTable),
          )((handle) =>
            handle.qb
              .from(BookmarkProjectionTable.tableName)
              .select("byNamespace")
              .equals(String(BookmarkStore.make(account))),
          )
          expect(native.map((row) => row.characterId)).toEqual(["fox"])

          yield* Scope.close(owner.scope, Exit.void)
        }),
      ),
  )

  it.effect("opens lazily on first use and releases with the owner scope", () =>
    Effect.gen(function* () {
      const database = uniqueDatabase("lazy")
      const journal = yield* EventJournal.makeMemory
      const owner = yield* openOwner(database)
      expect((yield* owner.owner.session)._tag).toBe("Uninitialized")

      // Building the replica layer wires the projection but opens nothing.
      const replica = yield* openReplica(journal, owner.database)
      expect((yield* owner.owner.session)._tag).toBe("Uninitialized")

      const rows = yield* NoteProjection.all.pipe(
        Effect.provide(replica.context),
      )
      expect(rows).toEqual([])
      expect((yield* owner.owner.session)._tag).toBe("Open")

      yield* Scope.close(owner.scope, Exit.void)
      expect((yield* owner.owner.session)._tag).toBe("Released")
      const afterClose = yield* owner.owner.acquire.pipe(Effect.exit)
      expect(normalizedError(afterClose)).toMatchObject({
        _tag: "SessionError",
      })

      yield* Scope.close(replica.scope, Exit.void)
    }),
  )

  it.effect(
    "merged providers follow Context last-wins and the winner is checked",
    () =>
      Effect.gen(function* () {
        const compatibleDatabase = uniqueDatabase("merged-compatible")
        const incompatibleDatabase = uniqueDatabase("merged-incompatible")
        const compatibleOwner = yield* openWithSchema(
          compatibleDatabase,
          NoteProjectionSchema,
        )
        const incompatibleOwner = yield* openWithSchema(
          incompatibleDatabase,
          ControlOnlySchema,
        )
        // Context's standard one-provider/last-wins rule: the second provision
        // replaces the first. The winner is still checked against the actual
        // tables, so an incompatible merge cannot masquerade as healthy.
        const merged = Context.merge(
          Context.make(ProjectionDatabase, compatibleOwner.database),
          Context.make(ProjectionDatabase, incompatibleOwner.database),
        )
        const winner = Context.get(merged, ProjectionDatabase)
        const passed = yield* winner
          .use(Projection.version(NoteProjectionTable))(() =>
            Effect.succeed("ok"),
          )
          .pipe(Effect.exit)
        expect(normalizedError(passed)).toMatchObject({
          _tag: "ProjectionDatabaseMismatch",
          reason: "missing-table",
        })
        const first = yield* compatibleOwner.database.use(
          Projection.version(NoteProjectionTable),
        )(() => Effect.succeed("ok"))
        expect(first).toBe("ok")

        yield* Scope.close(compatibleOwner.scope, Exit.void)
        yield* Scope.close(incompatibleOwner.scope, Exit.void)
      }),
  )
})
