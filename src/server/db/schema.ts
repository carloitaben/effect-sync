import { integer, primaryKey, sqliteTable, text } from "drizzle-orm/sqlite-core"
import { CharacterStatus } from "../../character/Character.ts"
import { Roles } from "../../dev/fixtures.ts"

/** Demo users. Server-authoritative, never replicated. */
export const users = sqliteTable("users", {
  id: text().primaryKey(),
  name: text().notNull(),
})

/** Which characters exist (server-authoritative). StoreMapping only resolves these. */
export const characters = sqliteTable("characters", {
  id: text().primaryKey(),
})

/**
 * Projection of the replicated CharacterRow. Written by the EventLog server handlers in
 * the same transaction as the accepted events; rebuildable from `effect_events`.
 */
export const characterProjection = sqliteTable("character_projection", {
  id: text()
    .primaryKey()
    .references(() => characters.id),
  name: text().notNull(),
  species: text().notNull(),
  status: text({ enum: CharacterStatus.literals }).notNull(),
  isArchived: integer({ mode: "boolean" }).notNull(),
})

/** owner = read + write, viewer = read only. Server-authoritative. */
export const characterAccess = sqliteTable(
  "character_access",
  {
    characterId: text()
      .notNull()
      .references(() => characters.id),
    userId: text()
      .notNull()
      .references(() => users.id),
    role: text({ enum: Roles }).notNull(),
  },
  (t) => [primaryKey({ columns: [t.characterId, t.userId] })],
)

/** EventLog identity (one per user per installation), bound to a user and its signing key. */
export const identities = sqliteTable("identities", {
  publicKey: text().primaryKey(),
  userId: text()
    .notNull()
    .references(() => users.id),
  signingPublicKey: text().notNull(),
  createdAt: integer({ mode: "timestamp_ms" }).notNull(),
})

/**
 * Upload batches refused by authorizeWrite. The client gets an `Unauthorized` protocol
 * error, but EventLog only logs it at Debug and retries the same batch forever, so this
 * table is where a refusal stays observable. One row per (identity, store), counting retries.
 */
export const syncRejections = sqliteTable(
  "sync_rejections",
  {
    publicKey: text().notNull(),
    storeId: text().notNull(),
    userId: text(),
    entryCount: integer().notNull(),
    reason: text().notNull(),
    attempts: integer().notNull(),
    firstAt: integer({ mode: "timestamp_ms" }).notNull(),
    lastAt: integer({ mode: "timestamp_ms" }).notNull(),
  },
  (t) => [primaryKey({ columns: [t.publicKey, t.storeId] })],
)
