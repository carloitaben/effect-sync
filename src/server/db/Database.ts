import { SqliteClient } from "@effect/sql-sqlite-node"
import { sql } from "drizzle-orm"
import * as SQLiteDrizzle from "drizzle-orm/effect-sqlite-node"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"

/** Drizzle on top of the shared Effect SqliteClient, so it joins EventLog's SQL transactions. */
const make = Effect.gen(function* () {
  const db = yield* SQLiteDrizzle.make()
  yield* db.run(sql`PRAGMA foreign_keys = ON`)
  return db
})

export class Database extends Context.Service<
  Database,
  Effect.Success<typeof make>
>()("test-event/Database", {
  make,
}) {}

/**
 * Exposes both Drizzle (`Database`) and the raw `SqlClient`, built from one connection.
 * `provideMerge` keeps SqlClient visible to SqlEventLogServerUnencrypted.
 */
export const layerFile = (filename: string) =>
  Layer.effect(Database, Database.make).pipe(
    Layer.provide(SQLiteDrizzle.DefaultServices),
    Layer.provideMerge(SqliteClient.layer({ filename })),
  )
