import { and, asc, desc, eq, or, sql } from "drizzle-orm"
import * as Schema from "effect/Schema"
import * as SqlSchema from "effect/sql/SqlSchema"
import { CharacterStatus } from "../../character/Character.ts"
import type { DirectoryQuery } from "../../directory/Directory.ts"
import { DirectoryRow } from "../../directory/Directory.ts"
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
  const queryRows = SqlSchema.findAll({
    Request: Schema.Struct({
      userId: Schema.String,
      search: Schema.String,
      status: Schema.optionalKey(CharacterStatus),
      isArchived: Schema.optionalKey(Schema.Boolean),
      sort: Schema.Literals(["name", "species", "status"]),
      direction: Schema.Literals(["asc", "desc"]),
    }),
    Result: DirectoryRow,
    execute: ({ userId, search, status, isArchived, sort, direction }) => {
      const clauses = [
        eq(characterAccess.userId, userId),
        ...(status === undefined
          ? []
          : [eq(characterProjection.status, status)]),
        ...(isArchived === undefined
          ? []
          : [eq(characterProjection.isArchived, isArchived)]),
        ...(search === ""
          ? []
          : [
              or(
                sql`instr(lower(${characterProjection.name}), lower(${search})) > 0`,
                sql`instr(lower(${characterProjection.species}), lower(${search})) > 0`,
              )!,
            ]),
      ]
      const orderColumn = {
        name: sql`lower(${characterProjection.name})`,
        species: sql`lower(${characterProjection.species})`,
        status: characterProjection.status,
      }[sort]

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
          direction === "asc" ? asc(orderColumn) : desc(orderColumn),
          direction === "asc"
            ? asc(characterProjection.id)
            : desc(characterProjection.id),
        )
    },
  })
  return queryRows({
    userId,
    search: normalized.search,
    ...(normalized.status === undefined ? {} : { status: normalized.status }),
    ...(normalized.isArchived === undefined
      ? {}
      : { isArchived: normalized.isArchived }),
    sort: normalized.sort,
    direction: normalized.direction,
  })
}
