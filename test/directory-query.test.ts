import { describe, expect, it } from "@effect/vitest"
import { sql } from "drizzle-orm"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import {
  DirectoryQuery,
  filterAndSortDirectory,
  normalizeDirectoryQuery,
  type DirectoryRow,
} from "../src/directory/Directory.ts"
import { queryDirectory } from "../src/server/directory/query.ts"
import { setup } from "./setup.ts"

const row = (id: string, name: string): DirectoryRow => ({
  id,
  name,
  species: "fox",
  status: "active",
  isArchived: false,
  role: "owner",
})

describe("directory query", () => {
  it("decodes shared defaults and leaves optional filters unset", () => {
    expect(normalizeDirectoryQuery({})).toEqual({
      search: "",
      sort: "name",
      direction: "asc",
    })
  })

  it("validates URL search through Effect's Standard Schema adapter", async () => {
    const standard = Schema.toStandardSchemaV1(DirectoryQuery)
    const result = await standard["~standard"].validate({
      search: "fox",
      isArchived: true,
    })
    expect(result).toEqual({
      value: {
        search: "fox",
        isArchived: true,
        sort: "name",
        direction: "asc",
      },
    })
  })

  it("uses literal search and stable code-point ordering", () => {
    const rows = [row("b", "A%_100"), row("a", "A%_100"), row("astral", "😀")]
    expect(
      filterAndSortDirectory(rows, { search: "%_", sort: "name" }).map(
        (item) => item.id,
      ),
    ).toEqual(["a", "b"])
    expect(
      filterAndSortDirectory([row("bmp", "\uE000"), row("astral", "😀")], {
        sort: "name",
      }).map((item) => item.id),
    ).toEqual(["bmp", "astral"])
  })

  it.live("decodes SQLite values and rejects corrupt persisted statuses", () =>
    Effect.gen(function* () {
      const { server } = yield* setup
      const query = normalizeDirectoryQuery({})
      const rows = yield* queryDirectory(server.current.db, "alice", query)
      expect(rows[0]).toMatchObject({
        id: "fox",
        status: "draft",
        isArchived: false,
        role: "owner",
      })

      yield* server.current.db.run(
        sql`UPDATE character_projection SET status = 'corrupt' WHERE id = 'fox'`,
      )
      const result = yield* Effect.result(
        queryDirectory(server.current.db, "alice", query),
      )
      expect(result._tag).toBe("Failure")
      if (result._tag === "Failure")
        expect(result.failure._tag).toBe("SchemaError")

      yield* server.current.db.run(
        sql`UPDATE character_projection SET status = 'draft' WHERE id = 'fox'`,
      )
      yield* server.current.db.run(
        sql`UPDATE character_access SET role = 'corrupt' WHERE characterId = 'fox' AND userId = 'alice'`,
      )
      const corruptRole = yield* Effect.result(
        queryDirectory(server.current.db, "alice", query),
      )
      expect(corruptRole._tag).toBe("Failure")
      if (corruptRole._tag === "Failure")
        expect(corruptRole.failure._tag).toBe("SchemaError")
    }),
  )
})
