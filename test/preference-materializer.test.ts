import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import { EventJournal, type EventLogMessage } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Schema from "effect/Schema"
import {
  PreferenceProjection,
  preferenceValuesOf,
} from "../src/preferences/PreferenceProjection.ts"
import {
  PreferenceStore,
  UserPreferenceAssignment,
  userPreferenceDefaults,
} from "../src/preferences/Preferences.ts"
import { ProjectionError } from "../src/replication/projection/ProjectionMaterializer.ts"
import {
  assignment,
  coldReplay,
  importRemote,
  inspectMeta,
  inspectPreferenceRows,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  preferenceMaterializer,
  readRawPreferenceRows,
  remoteEntry,
  uniqueDatabase,
  writeLocal,
  writeRawPreferenceRow,
} from "./preference-materializer-harness.ts"

const account = "alice"
const storeId: EventLogMessage.StoreId = PreferenceStore.make(account)
const namespace = String(storeId)
const remoteId = Schema.decodeSync(EventJournal.RemoteId)(new Uint8Array(16))

beforeAll(installJournalGlobals)

const setup = (label: string) =>
  Effect.gen(function* () {
    const projectionDatabase = uniqueDatabase(`${label}-projection`)
    const journalDatabase = uniqueDatabase(`${label}-journal`)
    const owner = yield* makeOwner(projectionDatabase)
    const journal = yield* makeJournal(journalDatabase)
    const materializer = yield* preferenceMaterializer({
      account,
      owner,
      journal,
    })
    const bob = yield* preferenceMaterializer({
      account: "bob",
      owner,
      journal,
    })
    return {
      projectionDatabase,
      journalDatabase,
      owner,
      journal,
      materializer,
      bob,
    }
  })

const bySetting = (
  rows: ReadonlyArray<{ readonly setting: string; readonly value: boolean }>,
) => new Map(rows.map((row) => [row.setting, row.value]))

const typedFailure = <A, E>(exit: Exit.Exit<A, E>): E => {
  if (Exit.isSuccess(exit)) throw new Error("expected a failure")
  const failure = Cause.findErrorOption(exit.cause)
  if (failure._tag === "None") throw new Error("expected a typed failure")
  return failure.value
}

describe("preference projection materializer", () => {
  it.live(
    "matches native cold replay for late older, newer patch, duplicates, missing-row patch, remove, and explicit default",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, materializer } =
            yield* setup("parity")
          const expectParity = Effect.gen(function* () {
            const rows = yield* materializer.all
            const oracle = yield* coldReplay(journal, storeId)
            expect(bySetting(rows)).toEqual(oracle)
            return rows
          })

          // A fresh namespace is unreadable until apply certifies its empty state.
          expect((yield* Effect.exit(materializer.all))._tag).toBe("Failure")
          yield* materializer.apply
          expect(yield* materializer.all).toEqual([])
          expect(
            yield* inspectPreferenceRows(projectionDatabase, namespace),
          ).toEqual([])
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toMatchObject({ schemaVersion: 1, revision: 1 })

          yield* writeLocal(journal, [
            UserPreferenceAssignment.set(assignment("showMatureContent", true))
              .payload,
            UserPreferenceAssignment.set(
              assignment("blurSensitiveImages", false),
            ).payload,
          ])
          expect(yield* materializer.apply).toMatchObject({
            appliedEntries: 2,
            changedRows: 2,
          })
          yield* expectParity

          // A late older patch loses to the newer set for that field.
          yield* importRemote(journal, remoteId, [
            remoteEntry(
              1,
              1,
              UserPreferenceAssignment.patch("showMatureContent", {
                value: false,
              }).payload,
            ),
          ])
          expect(yield* materializer.apply).toMatchObject({
            appliedEntries: 1,
            changedRows: 0,
          })
          expect(bySetting(yield* expectParity).get("showMatureContent")).toBe(
            true,
          )

          // A duplicate apply of the same journal is a no-op.
          expect(yield* materializer.apply).toMatchObject({
            appliedEntries: 0,
            changedRows: 0,
          })

          // A newer patch writes the existing row.
          yield* importRemote(journal, remoteId, [
            remoteEntry(
              Date.now() + 10,
              2,
              UserPreferenceAssignment.patch("showMatureContent", {
                value: false,
              }).payload,
            ),
          ])
          yield* materializer.apply
          expect(bySetting(yield* expectParity).get("showMatureContent")).toBe(
            false,
          )

          // A patch with no row never creates one.
          yield* importRemote(journal, remoteId, [
            remoteEntry(
              Date.now() + 20,
              3,
              UserPreferenceAssignment.patch("showUnlistedCharacters", {
                value: true,
              }).payload,
            ),
          ])
          yield* materializer.apply
          const afterMissing = yield* expectParity
          expect(afterMissing.map((row) => row.setting)).not.toContain(
            "showUnlistedCharacters",
          )

          // A remove deletes the row instead of assigning a default.
          yield* importRemote(journal, remoteId, [
            remoteEntry(
              Date.now() + 30,
              4,
              UserPreferenceAssignment.remove("blurSensitiveImages").payload,
            ),
          ])
          yield* materializer.apply
          const afterRemove = yield* expectParity
          expect(afterRemove.map((row) => row.setting)).not.toContain(
            "blurSensitiveImages",
          )

          // A newer patch after a removal must not resurrect the row (the old
          // handler assigned the patched value or a default instead).
          yield* importRemote(journal, remoteId, [
            remoteEntry(
              Date.now() + 35,
              5,
              UserPreferenceAssignment.patch("blurSensitiveImages", {
                value: true,
              }).payload,
            ),
          ])
          yield* materializer.apply
          expect((yield* expectParity).map((row) => row.setting)).not.toContain(
            "blurSensitiveImages",
          )

          // An explicit assignment equal to today's default still persists.
          yield* importRemote(journal, remoteId, [
            remoteEntry(
              Date.now() + 40,
              6,
              UserPreferenceAssignment.set(
                assignment("showMatureContent", false),
              ).payload,
            ),
          ])
          yield* materializer.apply
          const explicitDefault = yield* expectParity
          expect(explicitDefault).toContainEqual({
            namespace,
            setting: "showMatureContent",
            value: false,
          })
        }),
      ),
  )

  it.live(
    "keeps defaults at read time and persists only explicit assignments",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, materializer, bob } =
            yield* setup("defaults")

          expect(preferenceValuesOf([])).toEqual(userPreferenceDefaults)
          expect(preferenceValuesOf([])).not.toBe(preferenceValuesOf([]))
          expect(Object.keys(preferenceValuesOf([]))).toHaveLength(3)
          expect(
            yield* inspectPreferenceRows(projectionDatabase, namespace),
          ).toEqual([])

          yield* writeLocal(journal, [
            UserPreferenceAssignment.set(assignment("showMatureContent", false))
              .payload,
          ])
          yield* materializer.apply
          const explicit = yield* materializer.all
          expect(explicit).toEqual([
            { namespace, setting: "showMatureContent", value: false },
          ])
          expect(preferenceValuesOf(explicit)).toEqual(userPreferenceDefaults)

          yield* writeLocal(journal, [
            UserPreferenceAssignment.remove("showMatureContent").payload,
          ])
          yield* materializer.apply
          expect(yield* materializer.all).toEqual([])
          expect(preferenceValuesOf(yield* materializer.all)).toEqual(
            userPreferenceDefaults,
          )

          // A missing-row patch does not create an assignment.
          yield* writeLocal(journal, [
            UserPreferenceAssignment.patch("showUnlistedCharacters", {
              value: true,
            }).payload,
          ])
          yield* materializer.apply
          expect(yield* materializer.all).toEqual([])

          // The sibling account namespace is untouched by Alice's writes.
          yield* bob.apply
          expect(yield* bob.all).toEqual([])
        }),
      ),
  )

  it.live(
    "warm reopen uses durable progress and rows without a cached default row",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, owner, materializer } =
            yield* setup("warm")
          yield* writeLocal(journal, [
            UserPreferenceAssignment.set(assignment("showMatureContent", true))
              .payload,
          ])
          yield* materializer.apply
          const entriesBefore = (yield* journal.entries).map(
            (entry) => entry.idString,
          )

          const reopened = yield* preferenceMaterializer({
            account,
            owner,
            journal,
          })
          expect(yield* reopened.all).toEqual([
            { namespace, setting: "showMatureContent", value: true },
          ])
          const noop = yield* reopened.apply
          expect(noop.appliedEntries).toBe(0)
          expect(
            yield* inspectPreferenceRows(projectionDatabase, namespace),
          ).toEqual([{ namespace, setting: "showMatureContent", value: true }])
          expect(
            (yield* journal.entries).map((entry) => entry.idString),
          ).toEqual(entriesBefore)

          const rebuilt = yield* reopened.rebuild
          expect(rebuilt.rebuilt).toBe(true)
          expect(yield* reopened.all).toEqual([
            { namespace, setting: "showMatureContent", value: true },
          ])
          expect(
            (yield* journal.entries).map((entry) => entry.idString),
          ).toEqual(entriesBefore)
        }),
      ),
  )

  it.live(
    "a malformed derived assignment is a visible failure that rebuild recovers from the journal",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, materializer } =
            yield* setup("corrupt")
          yield* writeLocal(journal, [
            UserPreferenceAssignment.set(assignment("showMatureContent", true))
              .payload,
          ])
          yield* materializer.apply
          const entriesBefore = (yield* journal.entries).map(
            (entry) => entry.idString,
          )

          yield* writeRawPreferenceRow(projectionDatabase, {
            namespace,
            setting: "showMatureContent",
            value: "not-a-boolean",
          })

          const failure = typedFailure(
            yield* materializer.all.pipe(Effect.exit),
          )
          expect(failure).toBeInstanceOf(ProjectionError)

          yield* materializer.rebuild
          expect(yield* materializer.all).toEqual([
            { namespace, setting: "showMatureContent", value: true },
          ])
          expect(yield* readRawPreferenceRows(projectionDatabase)).toEqual([
            { namespace, setting: "showMatureContent", value: true },
          ])
          expect(
            (yield* journal.entries).map((entry) => entry.idString),
          ).toEqual(entriesBefore)
        }),
      ),
  )

  it.live(
    "an undecodable journal payload is an explicit projection failure, not defaults",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, materializer } = yield* setup("bad-journal")
          yield* journal.write({
            event: UserPreferenceAssignment.tag,
            primaryKey: "showMatureContent",
            payload: new Uint8Array([1, 2, 3]),
            effect: () => Effect.void,
          })
          const failure = typedFailure(
            yield* materializer.apply.pipe(Effect.exit),
          )
          expect(failure).toBeInstanceOf(ProjectionError)
        }),
      ),
  )

  it("declares the preference table schema without widening the event contract", () => {
    expect(PreferenceProjection.schemaVersion).toBe(1)
    expect(PreferenceProjection.table).toBe("preference-resource")
    expect(UserPreferenceAssignment.tag).toBe("UserPreferenceAssignment.v1")
    expect(userPreferenceDefaults).toEqual({
      showMatureContent: false,
      blurSensitiveImages: true,
      showUnlistedCharacters: false,
    })
  })
})
