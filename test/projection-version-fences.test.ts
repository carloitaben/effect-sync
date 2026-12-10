import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as Tracer from "effect/Tracer"
import {
  BookmarkProjection,
  type BookmarkProjectionRow,
} from "../src/bookmarks/BookmarkProjection.ts"
import { BookmarkRow, BookmarkStore } from "../src/bookmarks/Bookmarks.ts"
import {
  bookmark,
  bookmarkMaterializer,
  inspectMeta,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  uniqueDatabase,
  writeLocal,
} from "./bookmark-materializer-harness.ts"

beforeAll(installJournalGlobals)

describe("projection schema version fences", () => {
  it.live(
    "records safe operation spans and successful materialization counts",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const spans: Array<Tracer.NativeSpan> = []
          const tracer = Tracer.make({
            span(options) {
              const span = new Tracer.NativeSpan(options)
              spans.push(span)
              return span
            },
          })
          const projectionDatabase = uniqueDatabase("tracing")
          const journal = yield* makeJournal(uniqueDatabase("tracing-journal"))
          const owner = yield* makeOwner(projectionDatabase)
          const v1 = yield* bookmarkMaterializer({
            account: "alice",
            owner,
            journal,
          })

          const run = <A, E>(effect: Effect.Effect<A, E>) =>
            Effect.provideService(effect, Tracer.Tracer, tracer)
          yield* run(v1.apply)
          yield* run(v1.apply)
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
          yield* run(v1.apply)
          yield* run(v1.rebuild)
          const v2 = yield* bookmarkMaterializer({
            account: "alice",
            owner,
            journal,
            domain: { ...BookmarkProjection, schemaVersion: 2 },
          })
          yield* run(v2.apply)

          const operations = spans.filter((span) =>
            span.name.startsWith("projection."),
          )
          expect(operations.map((span) => span.name)).toEqual([
            "projection.apply",
            "projection.apply",
            "projection.apply",
            "projection.rebuild",
            "projection.apply",
          ])
          const attributes = operations.map((span) =>
            Object.fromEntries(span.attributes),
          )
          expect(attributes).toEqual([
            {
              operation: "apply",
              schemaVersion: 1,
              appliedEntries: 0,
              changedRows: 0,
              rebuilt: false,
              revision: 0,
            },
            {
              operation: "apply",
              schemaVersion: 1,
              appliedEntries: 0,
              changedRows: 0,
              rebuilt: false,
              revision: 0,
            },
            {
              operation: "apply",
              schemaVersion: 1,
              appliedEntries: 1,
              changedRows: 1,
              rebuilt: false,
              revision: 1,
            },
            {
              operation: "rebuild",
              schemaVersion: 1,
              appliedEntries: 1,
              changedRows: 1,
              rebuilt: true,
              revision: 2,
            },
            {
              operation: "apply",
              schemaVersion: 2,
              appliedEntries: 1,
              changedRows: 1,
              rebuilt: true,
              revision: 3,
            },
          ])
          for (const span of operations) {
            expect(
              [...span.attributes.keys()].some((key) =>
                /namespace|store|account|payload|cause/i.test(key),
              ),
            ).toBe(false)
          }
        }),
      ),
  )

  it.live("rejects stale persisted reads and rebuilds on apply", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projectionDatabase = uniqueDatabase("version-fence")
        const journal = yield* makeJournal(
          uniqueDatabase("version-fence-journal"),
        )
        const owner = yield* makeOwner(projectionDatabase)
        yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
        const v1 = yield* bookmarkMaterializer({
          account: "alice",
          owner,
          journal,
        })
        yield* v1.apply
        const v2 = yield* bookmarkMaterializer({
          account: "alice",
          owner,
          journal,
          domain: { ...BookmarkProjection, schemaVersion: 2 },
        })
        const readResult = yield* Effect.exit(v2.all)
        expect(readResult._tag).toBe("Failure")
        expect(
          readResult._tag === "Failure" ? String(readResult.cause) : "",
        ).toContain(
          "projection schema version mismatch; older state requires apply/rebuild, newer state requires compatible code",
        )
        expect((yield* Effect.exit(v2.get("fox")))._tag).toBe("Failure")
        expect(yield* v2.apply).toMatchObject({
          rebuilt: true,
          appliedEntries: 1,
        })
        expect((yield* v2.all).map((row) => row.characterId)).toEqual(["fox"])
      }),
    ),
  )

  it.live("commits an empty upgrade and refuses downgrade rebuilds", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projectionDatabase = uniqueDatabase("empty-version-fence")
        const journal = yield* makeJournal(
          uniqueDatabase("empty-version-journal"),
        )
        const owner = yield* makeOwner(projectionDatabase)
        const v1 = yield* bookmarkMaterializer({
          account: "alice",
          owner,
          journal,
        })
        yield* v1.rebuild
        const v2 = yield* bookmarkMaterializer({
          account: "alice",
          owner,
          journal,
          domain: { ...BookmarkProjection, schemaVersion: 2 },
        })
        expect(yield* v2.apply).toMatchObject({
          rebuilt: true,
          appliedEntries: 0,
          changedRows: 0,
        })
        expect(
          yield* inspectMeta(
            projectionDatabase,
            String(BookmarkStore.make("alice")),
          ),
        ).toMatchObject({
          schemaVersion: 2,
        })
        const downgradeRebuild = yield* Effect.exit(v1.rebuild)
        expect(downgradeRebuild._tag).toBe("Failure")
        expect(
          downgradeRebuild._tag === "Failure"
            ? String(downgradeRebuild.cause)
            : "",
        ).toContain(
          "projection schema version mismatch; older state requires apply/rebuild, newer state requires compatible code",
        )
        expect((yield* Effect.exit(v1.apply))._tag).toBe("Failure")
      }),
    ),
  )

  it.live(
    "schema rebuild starts from empty rows, not old materialized state",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projectionDatabase = uniqueDatabase("semantic-version-fence")
          const journal = yield* makeJournal(
            uniqueDatabase("semantic-version-journal"),
          )
          const owner = yield* makeOwner(projectionDatabase)
          yield* writeLocal(journal, [BookmarkRow.set(bookmark("fox", 1))])
          const v1 = yield* bookmarkMaterializer({
            account: "alice",
            owner,
            journal,
          })
          yield* v1.apply
          const domain = {
            ...BookmarkProjection,
            schemaVersion: 2,
            prepare: (
              input: Parameters<typeof BookmarkProjection.prepare>[0],
            ) =>
              BookmarkProjection.prepare(input).pipe(
                Effect.map(
                  (ops) =>
                    ops.map((op) =>
                      op._tag === "set"
                        ? {
                            ...op,
                            row: {
                              ...op.row,
                              characterId: `v2-${op.row.characterId}`,
                            },
                          }
                        : op,
                    ) as ReadonlyArray<
                      import("../src/replication/projection/ProjectionMaterializer.ts").ProjectionRowOp<BookmarkProjectionRow>
                    >,
                ),
              ),
          }
          const v2 = yield* bookmarkMaterializer({
            account: "alice",
            owner,
            journal,
            domain,
          })
          yield* v2.apply
          expect((yield* v2.all).map((row) => row.characterId)).toEqual([
            "v2-fox",
          ])
        }),
      ),
  )
})
