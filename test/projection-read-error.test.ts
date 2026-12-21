import { describe, expect, expectTypeOf, it } from "@effect/vitest"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import { ReadBookmarks } from "../src/bookmarks/Bookmarks.ts"
import {
  ListOutfits,
  ReadCharacter,
  ReadCharacterInitialized,
  ReadOutfit,
} from "../src/character/Character.ts"
import { ReadPreferences } from "../src/preferences/Preferences.ts"
import { ProjectionError as ProjectionBarrelError } from "../src/replication/projection/Projection.ts"
import {
  ProjectionBindingError as MaterializerBindingError,
  ProjectionError as MaterializerProjectionError,
  ProjectionRepairRequired as MaterializerRepairRequired,
} from "../src/replication/projection/ProjectionMaterializer.ts"
import {
  ProjectionBindingError,
  ProjectionDatabaseMismatch,
  ProjectionError,
  ProjectionReadError,
  ProjectionRepairRequired,
  SessionError,
} from "../src/replication/projection/ProjectionErrors.ts"
import { ReadNotes } from "./persistent/fixture.ts"

describe("projection read errors", () => {
  it("keeps constructor identity through the original paths", () => {
    expect(MaterializerProjectionError).toBe(ProjectionError)
    expect(MaterializerRepairRequired).toBe(ProjectionRepairRequired)
    expect(MaterializerBindingError).toBe(ProjectionBindingError)
    expect(ProjectionBarrelError).toBe(ProjectionError)
  })

  it("preserves exact failure messages", () => {
    const cause = new Error("storage failed")
    expect(new ProjectionError({ operation: "prepare", cause }).message).toBe(
      "projection prepare failed",
    )

    expect(
      new ProjectionRepairRequired({ reason: "schema-newer" }).message,
    ).toBe(
      "projection was created by a newer version; compatible code is required",
    )
    expect(
      new ProjectionRepairRequired({ reason: "schema-version" }).message,
    ).toBe(
      "projection schema version mismatch; older state requires apply/rebuild, newer state requires compatible code",
    )
    for (const reason of ["progress-unknown", "materialization"] as const)
      expect(new ProjectionRepairRequired({ reason }).message).toBe(
        `projection ${reason} requires an explicit local rebuild; the durable journal remains authoritative`,
      )

    expect(
      new ProjectionBindingError({
        storeId: "bookmark-resource",
        resourceKey: "alice",
      }).message,
    ).toBe(
      "projection namespace bookmark-resource is not bound to resource alice",
    )

    expect(
      new ProjectionDatabaseMismatch({
        table: "projection-meta",
        reason: "missing-table",
      }).message,
    ).toBe("projection database is missing table projection-meta")
    expect(
      new ProjectionDatabaseMismatch({
        table: "projection-meta",
        reason: "table-schema",
      }).message,
    ).toBe(
      "projection database declares a different schema for table projection-meta",
    )

    expect(new SessionError({ session: { _tag: "Released" } }).message).toBe(
      "projection session unavailable: Released",
    )
    expect(
      new SessionError({
        session: { _tag: "ReloadRequired", reason: { _tag: "Blocked" } },
      }).message,
    ).toBe("projection session unavailable: ReloadRequired")
  })

  it("recognizes every error class by instance identity", () => {
    expectTypeOf<ProjectionReadError>().toEqualTypeOf<
      | ProjectionError
      | ProjectionRepairRequired
      | ProjectionBindingError
      | ProjectionDatabaseMismatch
      | SessionError
    >()

    const errors: ReadonlyArray<unknown> = [
      new ProjectionError({ operation: "read", cause: new Error("read") }),
      new ProjectionRepairRequired({ reason: "progress-unknown" }),
      new ProjectionBindingError({
        storeId: "bookmark-resource",
        resourceKey: "alice",
      }),
      new ProjectionDatabaseMismatch({
        table: "projection-meta",
        reason: "missing-table",
      }),
      new SessionError({ session: { _tag: "Released" } }),
    ]

    for (const error of errors) {
      expect(Schema.is(ProjectionReadError)(error)).toBe(true)
      expect(Schema.decodeUnknownSync(ProjectionReadError)(error)).toBe(error)
    }
  })

  it("rejects plain lookalikes", () => {
    const lookalikes: ReadonlyArray<unknown> = [
      {
        _tag: "ProjectionError",
        operation: "read",
        cause: new Error("read"),
        message: "projection read failed",
      },
      {
        _tag: "ProjectionRepairRequired",
        reason: "progress-unknown",
        message:
          "projection progress-unknown requires an explicit local rebuild; the durable journal remains authoritative",
      },
      {
        _tag: "ProjectionBindingError",
        storeId: "bookmark-resource",
        resourceKey: "alice",
        message:
          "projection namespace bookmark-resource is not bound to resource alice",
      },
      {
        _tag: "ProjectionDatabaseMismatch",
        table: "projection-meta",
        reason: "missing-table",
        message: "projection database is missing table projection-meta",
      },
      {
        _tag: "SessionError",
        session: { _tag: "Released" },
        message: "projection session unavailable: Released",
      },
    ]

    for (const lookalike of lookalikes) {
      expect(Schema.is(ProjectionReadError)(lookalike)).toBe(false)
      expect(
        Option.isNone(
          Schema.decodeUnknownOption(ProjectionReadError)(lookalike),
        ),
      ).toBe(true)
    }
  })

  it("declares the shared schema instance on projection read queries", () => {
    for (const query of [
      ReadBookmarks,
      ReadPreferences,
      ReadCharacter,
      ReadCharacterInitialized,
      ReadOutfit,
      ListOutfits,
      ReadNotes,
    ] as const)
      expect(query.errorSchema).toBe(ProjectionReadError)

    expectTypeOf<
      [
        typeof ReadBookmarks.errorSchema.Type,
        typeof ReadPreferences.errorSchema.Type,
        typeof ReadCharacter.errorSchema.Type,
        typeof ReadCharacterInitialized.errorSchema.Type,
        typeof ReadOutfit.errorSchema.Type,
        typeof ListOutfits.errorSchema.Type,
        typeof ReadNotes.errorSchema.Type,
      ]
    >().toEqualTypeOf<
      [
        ProjectionReadError,
        ProjectionReadError,
        ProjectionReadError,
        ProjectionReadError,
        ProjectionReadError,
        ProjectionReadError,
        ProjectionReadError,
      ]
    >()
  })
})
