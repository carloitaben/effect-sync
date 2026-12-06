import { assert, describe, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as PubSub from "effect/PubSub"
import {
  IDBKeyRange as FakeKeyRange,
  indexedDB as fakeIndexedDB,
} from "fake-indexeddb"
import { afterAll, beforeAll, vi } from "vitest"

// P01 probe: native EventJournal commit/publish boundaries against
// fake-indexeddb. The browser probe does not cover the journal; source and these
// fake-IDB observations are recorded separately from browser transaction timing.

beforeAll(() => {
  vi.stubGlobal("indexedDB", fakeIndexedDB)
  vi.stubGlobal("IDBKeyRange", FakeKeyRange)
})

afterAll(() => {
  vi.unstubAllGlobals()
})

let databaseCounter = 0
const uniqueDatabase = () =>
  `p01-journal-probe-${Date.now()}-${databaseCounter++}-${Math.random().toString(36).slice(2)}`

const entry = (primaryKey: string, msecs?: number) =>
  new EventJournal.Entry({
    id: EventJournal.makeEntryIdUnsafe(msecs === undefined ? {} : { msecs }),
    event: "P01.Probe",
    primaryKey,
    payload: new Uint8Array([1]),
  })

const deleteDatabase = (database: string) =>
  Effect.sync(() => {
    fakeIndexedDB.deleteDatabase(database)
  })

describe("EventJournal IndexedDB commit and change boundaries (fake-indexeddb)", () => {
  it.effect(
    "publishes local writes only after commit and never publishes remote imports",
    () => {
      const database = uniqueDatabase()
      const now = Date.now()
      return Effect.scoped(
        Effect.gen(function* () {
          const journal = yield* EventJournal.makeIndexedDb({ database })
          const changes = yield* journal.changes

          const [local] = yield* journal.writeMany({
            entries: [
              {
                event: "P01.Probe",
                primaryKey: "row",
                payload: new Uint8Array([1]),
              },
            ],
            effect: (entries) => Effect.succeed(entries),
          })
          const published = yield* PubSub.takeAll(changes)

          const newer = entry("row", now + 1_000)
          yield* journal.writeFromRemote({
            remoteId: EventJournal.makeRemoteIdUnsafe(),
            entries: [
              new EventJournal.RemoteEntry({ remoteSequence: 1, entry: newer }),
            ],
            effect: () => Effect.void,
          })

          const older = entry("row", now - 5_000)
          let conflicts: ReadonlyArray<EventJournal.Entry> = []
          yield* journal.writeFromRemote({
            remoteId: EventJournal.makeRemoteIdUnsafe(),
            entries: [
              new EventJournal.RemoteEntry({ remoteSequence: 1, entry: older }),
            ],
            effect: (batch) =>
              Effect.sync(() => {
                conflicts = batch[0]?.conflicts ?? []
              }),
          })

          const failed = yield* Effect.exit(
            journal.writeMany({
              entries: [
                {
                  event: "P01.Probe",
                  primaryKey: "failed",
                  payload: new Uint8Array([2]),
                },
              ],
              effect: () => Effect.fail("rejected"),
            }),
          )
          const afterFailure = yield* PubSub.remaining(changes)
          const all = yield* journal.entries
          const byId = yield* journal.entriesById([
            older.id,
            local.id,
            EventJournal.makeEntryIdUnsafe(),
          ])

          assert.deepStrictEqual(
            published.map((item) => item.idString),
            [local.idString],
          )
          assert.deepStrictEqual(
            all.map((item) => item.idString),
            [older.idString, local.idString, newer.idString],
          )
          assert.deepStrictEqual(
            conflicts.map((item) => item.idString),
            [local.idString, newer.idString],
          )
          assert.strictEqual(failed._tag, "Failure")
          assert.strictEqual(afterFailure, 0)
          assert.strictEqual(byId[0]?.idString, older.idString)
          assert.strictEqual(byId[1]?.idString, local.idString)
          assert.strictEqual(byId[2], undefined)
        }),
      ).pipe(Effect.ensuring(deleteDatabase(database)))
    },
  )
})
