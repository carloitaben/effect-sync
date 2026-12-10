import {
  IndexedDb,
  IndexedDbDatabase,
  type IndexedDbQueryBuilder,
  type IndexedDbVersion,
} from "@effect/platform-browser"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { IDBKeyRange, indexedDB } from "fake-indexeddb"
import {
  ProjectionDatabase,
  makeAccountProjection,
  makeProjectionDatabase,
  type ProjectionDatabaseService,
  type Schema as ProjectionSchema,
} from "../../src/replication/browser/AccountProjection.ts"
import * as BrowserReplica from "../../src/replication/BrowserReplica.ts"
import {
  ProjectionMetaTable,
  ProjectionProgressTable,
  projectionVersion,
} from "../../src/replication/projection/ProjectionSchema.ts"
import {
  replicaAddressForDatabase,
  type ReplicaPlatform,
} from "../../src/replication/ReplicaPlatform.ts"
import { NoteProjectionTable, NoteReplica, NoteStore } from "./fixture.ts"

/**
 * Test-only composition for the ordinary feature: the actual native database,
 * the checked capability built from one owner, the fake IndexedDB seam, and
 * low-level inspection. The feature file never imports any of this.
 */

export const account = "alice"

/** The actual database declares the note table plus the shared controls. */
export const NoteProjectionVersion = projectionVersion(NoteProjectionTable)

export const NoteProjectionSchema = IndexedDbDatabase.make(
  NoteProjectionVersion,
  (api) =>
    Effect.gen(function* () {
      yield* api.createObjectStore(NoteProjectionTable.tableName)
      yield* api.createIndex(NoteProjectionTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionProgressTable.tableName)
      yield* api.createIndex(ProjectionProgressTable.tableName, "byNamespace")
      yield* api.createObjectStore(ProjectionMetaTable.tableName)
    }),
)

export const fakeIndexedDb = Layer.succeed(
  IndexedDb.IndexedDb,
  IndexedDb.make({ indexedDB, IDBKeyRange }),
)

let counter = 0
export const uniqueDatabase = (label: string) =>
  `persistent-vertical-${label}-${Date.now()}-${counter++}-${Math.random().toString(36).slice(2)}`

export const normalizedError = (exit: Exit.Exit<unknown, unknown>) => {
  if (Exit.isFailure(exit)) {
    const option = Cause.findErrorOption(exit.cause)
    if (option._tag === "Some") return option.value
  }
  return undefined
}

export const platformFor = (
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

export const openWithSchema = <Version extends IndexedDbVersion.AnyWithProps>(
  database: string,
  schema: ProjectionSchema<Version>,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const owner = yield* Scope.provide(
      makeAccountProjection({ database, schema, indexedDb: fakeIndexedDb }),
      scope,
    )
    return { owner, database: makeProjectionDatabase(owner), scope }
  })

export const openOwner = (database: string) =>
  openWithSchema(database, NoteProjectionSchema)

export const openReplica = (
  journal: EventJournal.EventJournal["Service"],
  database: ProjectionDatabaseService,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      NoteReplica.pipe(
        Layer.provide(
          Layer.succeed(BrowserReplica.Owner, {
            userId: account,
            platform: platformFor(journal),
          }),
        ),
        Layer.provide(Layer.succeed(ProjectionDatabase, database)),
      ),
      scope,
    )
    const service = Context.get(context, BrowserReplica.Service)
    const space = yield* service.space(NoteStore.make(account))
    return { context, space, scope }
  })

export const withSchema = <Version extends IndexedDbVersion.AnyWithProps, A, E>(
  database: string,
  schema: ProjectionSchema<Version>,
  f: (
    qb: IndexedDbQueryBuilder.IndexedDbQueryBuilder<Version>,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const qb = yield* schema.getQueryBuilder
    return yield* f(qb)
  }).pipe(
    Effect.provide(schema.layer(database).pipe(Layer.provide(fakeIndexedDb))),
    Effect.orDie,
  )

export const inspectRows = (database: string) =>
  withSchema(database, NoteProjectionSchema, (qb) =>
    qb
      .from(NoteProjectionTable.tableName)
      .select("byNamespace")
      .equals(NoteStore.make(account)),
  )

export const clearRows = (database: string) =>
  withSchema(database, NoteProjectionSchema, (qb) =>
    qb
      .from(NoteProjectionTable.tableName)
      .delete("byNamespace")
      .equals(NoteStore.make(account)),
  )
