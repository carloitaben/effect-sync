import { describe, expect, it } from "@effect/vitest"
import { EventJournal } from "effect/eventlog"
import * as fc from "fast-check"
import {
  makeConflictIndex,
  makeConflictLookup,
} from "../src/replication/JournalReplay.ts"

// Fixture-only native entry ID bytes: opaque ordering data, not UUID encoding.
const deterministicEntryId = (msecs: number, entropy: number) => {
  const bytes = new Uint8Array(16)
  bytes[5] = msecs
  bytes[6] = 0x70
  bytes[8] = 0x80
  bytes[15] = entropy
  return EventJournal.EntryId.make(bytes)
}

const makeEntry = (
  msecs: number,
  event: string,
  primaryKey: string,
  entropy: number,
) =>
  new EventJournal.Entry({
    id: deterministicEntryId(msecs, entropy),
    event,
    primaryKey,
    payload: new Uint8Array(),
  })

describe("journal conflict index", () => {
  it("preserves source order and excludes equal IDs for an older incoming entry", () => {
    const later = makeEntry(2, "a:b", "c", 1)
    const equal = makeEntry(1, "a:b", "c", 2)
    const entries = [
      makeEntry(3, "a", "b:c", 3),
      later,
      equal,
      makeEntry(4, "a:b", "c", 4),
    ]
    expect(makeConflictIndex(entries)(equal)).toEqual([later, entries[3]])
    expect(makeConflictIndex(entries)(makeEntry(5, "a:b", "c", 5))).toEqual([])
  })

  it("excludes an entry with an equal ID copy", () => {
    const entry = makeEntry(1, "same", "row", 1)
    const equalIdCopy = new EventJournal.Entry({
      id: EventJournal.EntryId.make(entry.id.slice()),
      event: entry.event,
      primaryKey: entry.primaryKey,
      payload: entry.payload,
    })
    expect(makeConflictIndex([entry])(equalIdCopy)).toEqual([])
  })

  it("returns the same conflicts for every lookup-count hint", () => {
    const later = makeEntry(2, "event", "row", 1)
    const candidate = makeEntry(1, "event", "row", 2)
    const entries = [later, candidate]
    for (const lookupCount of [0, 1, 2]) {
      expect(makeConflictLookup(entries, lookupCount)(candidate)).toEqual([
        later,
      ])
    }
  })

  it("matches the full scan for seeded unsorted snapshots, duplicates and collisions", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            msecs: fc.integer({ min: 0, max: 20 }),
            event: fc.constantFrom("a", "a:", "a:b", "b"),
            primaryKey: fc.constantFrom("x", "x:", "x:y", "y"),
          }),
          { maxLength: 100 },
        ),
        fc.integer({ min: 0, max: 20 }),
        fc.constantFrom("a", "a:", "a:b", "b"),
        fc.constantFrom("x", "x:", "x:y", "y"),
        (rows, msecs, event, primaryKey) => {
          const entries = rows.map((row, index) =>
            makeEntry(row.msecs, row.event, row.primaryKey, index),
          )
          // Repeated references model duplicate entries; arbitrary generation
          // order also verifies that index buckets preserve snapshot order.
          const firstEntry = entries.at(0)
          if (firstEntry !== undefined && entries.length > 1) {
            entries.splice(1, 0, firstEntry)
          }
          const candidate = makeEntry(msecs, event, primaryKey, 255)
          const expected = entries.filter(
            (entry) =>
              entry.event === candidate.event &&
              entry.primaryKey === candidate.primaryKey &&
              EventJournal.Entry.Order(entry, candidate) > 0,
          )
          expect(makeConflictIndex(entries)(candidate)).toEqual(expected)
        },
      ),
      { seed: 34670210, numRuns: 300 },
    )
  })
})
