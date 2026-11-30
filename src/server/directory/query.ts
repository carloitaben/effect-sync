import { and, asc, desc, eq, or, sql } from "drizzle-orm"
import type { DirectoryQuery } from "../../directory/Directory.ts"
import { normalizeDirectoryQuery } from "../../directory/Directory.ts"
import type { Database } from "../db/Database.ts"
import { characterAccess, characterProjection } from "../db/schema.ts"

/** Query only the authenticated user's current memberships and projected characters. */
export const queryDirectory = (
  db: Database["Service"],
  userId: string,
  query: DirectoryQuery,
) => {
  const normalized = normalizeDirectoryQuery(query)
  const clauses = [
    eq(characterAccess.userId, userId),
    ...(normalized.status === undefined
      ? []
      : [eq(characterProjection.status, normalized.status)]),
    ...(normalized.isArchived === undefined
      ? []
      : [eq(characterProjection.isArchived, normalized.isArchived)]),
    ...(normalized.search === ""
      ? []
      : [
          or(
            sql`instr(lower(${characterProjection.name}), lower(${normalized.search})) > 0`,
            sql`instr(lower(${characterProjection.species}), lower(${normalized.search})) > 0`,
          )!,
        ]),
  ]
  const orderColumn = {
    name: sql`lower(${characterProjection.name})`,
    species: sql`lower(${characterProjection.species})`,
    status: characterProjection.status,
  }[normalized.sort]

  return db
    .select({
      id: characterProjection.id,
      name: characterProjection.name,
      species: characterProjection.species,
      status: characterProjection.status,
      isArchived: characterProjection.isArchived,
      role: characterAccess.role,
    })
    .from(characterAccess)
    .innerJoin(
      characterProjection,
      eq(characterAccess.characterId, characterProjection.id),
    )
    .where(and(...clauses))
    .orderBy(
      normalized.direction === "asc" ? asc(orderColumn) : desc(orderColumn),
      normalized.direction === "asc"
        ? asc(characterProjection.id)
        : desc(characterProjection.id),
    )
}
