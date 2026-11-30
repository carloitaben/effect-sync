import { describe, expect, it } from "@effect/vitest"
import * as Schema from "effect/Schema"
import {
  DirectoryQuery,
  filterAndSortDirectory,
  normalizeDirectoryQuery,
  type DirectoryRow,
} from "../src/directory/Directory.ts"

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
})
