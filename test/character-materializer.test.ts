import { beforeAll, describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { EventJournal, type EventLogMessage } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import {
  CharacterRow,
  OutfitRow,
  characterIdFromStoreId,
  storeIdFor,
} from "../src/character/Character.ts"
import {
  CharacterProjectionDomain,
  makeCharacterProjection,
} from "../src/character/CharacterMaterializer.ts"
import {
  CharacterProjectionVersion,
  characterPresenceOf,
  outfitsOf,
  resolveCharacter,
  type CharacterPresence,
  type CharacterProjectionRow,
} from "../src/character/CharacterProjection.ts"
import { inspectPendingEntries } from "../src/replication/JournalReplay.ts"
import {
  ProjectionBindingError,
  makeProjectionMaterializer,
  type ProjectionDomain,
  type ProjectionMaterializer,
} from "../src/replication/projection/ProjectionMaterializer.ts"
import { ProjectionControls } from "../src/replication/projection/ProjectionSchema.ts"
import {
  type CharacterOracle,
  type OraclePresence,
  character,
  coldReplay,
  importRemote,
  inspectCharacterRows,
  inspectMeta,
  inspectProgress,
  installJournalGlobals,
  makeJournal,
  makeOwner,
  outfit,
  remoteEntry,
  setCharacterRow,
  uniqueDatabase,
  withFallbackLock,
  writeDocumentUpdate,
  writeLocal,
} from "./character-materializer-harness.ts"

const characterId = "fox"
const storeId: EventLogMessage.StoreId = storeIdFor(characterId)
const namespace = String(storeId)
/** Local journal writes use the real clock, so "newer" remote ids must too. */
const newer = (offset = 0) => Date.now() + 1_000 + offset

beforeAll(installJournalGlobals)

const normalized = (rows: ReadonlyArray<CharacterProjectionRow>) => {
  const presence: CharacterPresence | undefined = characterPresenceOf(rows)
  return {
    presence: presence ?? ({ _tag: "none" } as const),
    outfits: outfitsOf(rows)
      .map(({ characterId, id, name }) => ({ characterId, id, name }))
      .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)),
  }
}

const plainOutfits = (rows: ReadonlyArray<CharacterProjectionRow>) =>
  outfitsOf(rows)
    .map(({ characterId, id, name }) => ({ characterId, id, name }))
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))

const normalizedOracle = (oracle: CharacterOracle) => ({
  presence: oracle.presence as OraclePresence,
  outfits: [...oracle.outfits]
    .map(({ characterId, id, name }) => ({ characterId, id, name }))
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)),
})

const setup = (label: string) =>
  Effect.gen(function* () {
    const projectionDatabase = uniqueDatabase(`${label}-projection`)
    const journalDatabase = uniqueDatabase(`${label}-journal`)
    const owner = yield* makeOwner(projectionDatabase)
    const journal = yield* makeJournal(journalDatabase)
    const materializer = yield* makeCharacterProjection({
      owner,
      journal,
      characterId,
    })
    return { projectionDatabase, journalDatabase, owner, journal, materializer }
  })

const expectParity = (
  materializer: ProjectionMaterializer<CharacterProjectionRow>,
  journal: EventJournal.EventJournal["Service"],
) =>
  Effect.gen(function* () {
    const rows = yield* materializer.all
    const oracle = yield* coldReplay(journal, storeId)
    expect(normalized(rows)).toEqual(normalizedOracle(oracle))
    return rows
  })

const sortedIds = (entries: ReadonlyArray<{ readonly idString: string }>) =>
  entries.map((entry) => entry.idString).sort()

const gatedDomain = (
  entered: Deferred.Deferred<void>,
  release: Deferred.Deferred<void>,
): ProjectionDomain<
  typeof CharacterProjectionVersion,
  CharacterProjectionRow
> => {
  let first = true
  return {
    ...CharacterProjectionDomain,
    prepare: (options) =>
      Effect.gen(function* () {
        if (first) {
          first = false
          yield* Deferred.succeed(entered, undefined)
          yield* Deferred.await(release)
        }
        return yield* CharacterProjectionDomain.prepare(options)
      }),
  }
}

describe("character projection materializer", () => {
  it.live(
    "matches native cold replay for set, patch, remove, late older entries, and field conflicts",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, materializer } =
            yield* setup("parity")

          yield* writeLocal(journal, [
            CharacterRow.set(character()),
            OutfitRow.set(outfit(characterId, "a")),
            OutfitRow.set(outfit(characterId, "b")),
          ])
          const first = yield* materializer.apply
          expect(first).toMatchObject({
            revision: 1,
            appliedEntries: 3,
            rebuilt: false,
          })
          yield* expectParity(materializer, journal)

          // A Yjs document entry is not structured state and is never replayed
          // by the projection; it must not advance the structured revision.
          yield* writeDocumentUpdate(
            journal,
            characterId,
            new Uint8Array([0, 1, 2]),
          )
          const ignored = yield* materializer.apply
          expect(ignored).toMatchObject({ revision: 1, appliedEntries: 0 })

          const remoteId = EventJournal.makeRemoteIdUnsafe()
          const lateEntries = [
            remoteEntry(
              50,
              0,
              CharacterRow.set(character({ name: "StaleFox" })),
            ),
            remoteEntry(
              25,
              1,
              CharacterRow.patch(characterId, { species: "stale" }),
            ),
            remoteEntry(
              newer(),
              2,
              CharacterRow.patch(characterId, { status: "retired" }),
            ),
            remoteEntry(
              25,
              3,
              OutfitRow.patch(
                { characterId, id: outfit(characterId, "a").id },
                {
                  name: "stale",
                },
              ),
            ),
            remoteEntry(
              newer(1_000),
              4,
              OutfitRow.patch(
                { characterId, id: outfit(characterId, "a").id },
                {
                  name: "New",
                },
              ),
            ),
            remoteEntry(
              newer(2_000),
              5,
              OutfitRow.remove({
                characterId,
                id: outfit(characterId, "b").id,
              }),
            ),
            remoteEntry(
              newer(3_000),
              6,
              OutfitRow.patch(
                { characterId, id: outfit(characterId, "ghost").id },
                { name: "Ghost" },
              ),
            ),
            // Same-field conflicts: the newer patch wins even when the older
            // patch is imported later.
            remoteEntry(
              60,
              7,
              CharacterRow.patch(characterId, { name: "StaleName" }),
            ),
            remoteEntry(
              newer(4_000),
              8,
              CharacterRow.patch(characterId, { name: "NewestName" }),
            ),
            remoteEntry(
              35,
              9,
              OutfitRow.patch(
                { characterId, id: outfit(characterId, "a").id },
                {
                  name: "StaleOutfit",
                },
              ),
            ),
          ]
          for (const entry of lateEntries) {
            yield* importRemote(journal, remoteId, [entry])
            expect((yield* materializer.apply).appliedEntries).toBe(1)
            yield* expectParity(materializer, journal)
          }

          const rows = yield* materializer.all
          const presence = characterPresenceOf(rows)
          expect(presence).toEqual({
            _tag: "base",
            row: character({ status: "retired", name: "NewestName" }),
          })
          expect(plainOutfits(rows)).toEqual([
            {
              characterId,
              id: outfit(characterId, "a").id,
              name: "New",
            },
          ])
          const outfitRow = rows.find((row) => row.payload._tag === "outfit")
          expect(outfitRow?.rowKey).toBe(
            OutfitRow.keyOf({ characterId, id: outfit(characterId, "a").id }),
          )
          expect(
            (yield* inspectMeta(projectionDatabase, namespace))?.revision,
          ).toBe(11)

          yield* importRemote(journal, remoteId, lateEntries)
          const duplicate = yield* materializer.apply
          expect(duplicate).toMatchObject({
            appliedEntries: 0,
            changedRows: 0,
          })
          yield* expectParity(materializer, journal)
        }),
      ),
  )

  it.live(
    "patch-only presence composes over a trusted bootstrap without a journal base",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, materializer } = yield* setup("patch-only")
          yield* writeLocal(journal, [
            CharacterRow.patch(characterId, { name: "Renamed" }),
            CharacterRow.patch(characterId, { species: "wolf" }),
          ])
          yield* materializer.apply
          yield* expectParity(materializer, journal)

          const presence = characterPresenceOf(yield* materializer.all)
          expect(presence).toEqual({
            _tag: "patched",
            fields: { name: "Renamed", species: "wolf" },
          })
          // No base exists, so this must not claim journal authority and must
          // not block the trusted bootstrap seed.
          const seed = character({ name: "Seed", species: "seed" })
          expect(resolveCharacter(presence, undefined)).toEqual({
            character: undefined,
            provenance: "none",
          })
          expect(resolveCharacter(presence, seed)).toEqual({
            character: character({
              name: "Renamed",
              species: "wolf",
            }),
            provenance: "bootstrap",
          })
        }),
      ),
  )

  it.live(
    "remove is final for bootstrap and later patches; a later set establishes a base",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, materializer } = yield* setup("remove-final")
          yield* writeLocal(journal, [CharacterRow.set(character())])
          yield* materializer.apply
          yield* expectParity(materializer, journal)

          const remoteId = EventJournal.makeRemoteIdUnsafe()
          yield* importRemote(journal, remoteId, [
            remoteEntry(newer(), 0, CharacterRow.remove(characterId)),
          ])
          yield* materializer.apply
          yield* expectParity(materializer, journal)
          const removed = characterPresenceOf(yield* materializer.all)
          expect(removed).toEqual({ _tag: "removed" })
          expect(
            resolveCharacter(removed, character({ name: "Cached" })),
          ).toEqual({ character: undefined, provenance: "journal" })

          yield* importRemote(journal, remoteId, [
            remoteEntry(
              newer(1_000),
              1,
              CharacterRow.patch(characterId, { name: "Resurrected" }),
            ),
          ])
          yield* materializer.apply
          yield* expectParity(materializer, journal)
          const stillRemoved = characterPresenceOf(yield* materializer.all)
          expect(stillRemoved).toEqual({ _tag: "removed" })
          expect(
            resolveCharacter(stillRemoved, character({ name: "Cached" })),
          ).toEqual({ character: undefined, provenance: "journal" })

          yield* importRemote(journal, remoteId, [
            remoteEntry(
              newer(2_000),
              2,
              CharacterRow.set(character({ name: "Restored" })),
            ),
          ])
          yield* materializer.apply
          yield* expectParity(materializer, journal)
          const restored = characterPresenceOf(yield* materializer.all)
          expect(restored).toEqual({
            _tag: "base",
            row: character({ name: "Restored" }),
          })
          expect(
            resolveCharacter(restored, character({ name: "Cached" })),
          ).toEqual({
            character: character({ name: "Restored" }),
            provenance: "journal",
          })
        }),
      ),
  )

  it.live(
    "outfits use their native declared key and remove only the matching row",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, materializer } = yield* setup("outfits")
          yield* writeLocal(journal, [
            CharacterRow.set(character()),
            OutfitRow.set(outfit(characterId, "a")),
            OutfitRow.set(outfit(characterId, "b")),
          ])
          yield* materializer.apply

          const remoteId = EventJournal.makeRemoteIdUnsafe()
          yield* importRemote(journal, remoteId, [
            remoteEntry(
              newer(),
              0,
              OutfitRow.remove({
                characterId,
                id: outfit(characterId, "a").id,
              }),
            ),
          ])
          yield* materializer.apply
          yield* expectParity(materializer, journal)

          const rows = yield* materializer.all
          expect(characterPresenceOf(rows)).toEqual({
            _tag: "base",
            row: character(),
          })
          expect(plainOutfits(rows)).toEqual([
            { characterId, id: outfit(characterId, "b").id, name: "b" },
          ])
          expect(
            rows.find((row) => row.payload._tag === "outfit")?.rowKey,
          ).toBe(
            OutfitRow.keyOf({ characterId, id: outfit(characterId, "b").id }),
          )
        }),
      ),
  )

  it.live(
    "rebuild re-derives only the character namespace and preserves journal ids, pending uploads, and siblings",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { journal, projectionDatabase, materializer } =
            yield* setup("rebuild")
          yield* writeLocal(journal, [
            CharacterRow.set(character()),
            OutfitRow.set(outfit(characterId, "a")),
          ])
          yield* materializer.apply

          const siblingNamespace = String(storeIdFor("wolf"))
          yield* setCharacterRow(projectionDatabase, {
            namespace: siblingNamespace,
            rowKey: "character",
            payload: {
              _tag: "character",
              presence: { _tag: "removed" },
            },
          })
          yield* setCharacterRow(projectionDatabase, {
            namespace,
            rowKey: "character",
            payload: {
              _tag: "character",
              presence: { _tag: "base", row: character({ name: "Bogus" }) },
            },
          })

          const journalIdsBefore = sortedIds(yield* journal.entries)
          const remoteId = EventJournal.makeRemoteIdUnsafe()
          const pendingBefore = sortedIds(
            yield* inspectPendingEntries(journal, remoteId),
          )

          const rebuilt = yield* materializer.rebuild
          expect(rebuilt.rebuilt).toBe(true)
          expect(rebuilt.revision).toBe(2)

          const rows = yield* inspectCharacterRows(
            projectionDatabase,
            namespace,
          )
          expect(normalized(rows)).toEqual({
            presence: { _tag: "base", row: character() },
            outfits: [
              {
                characterId,
                id: outfit(characterId, "a").id,
                name: "a",
              },
            ],
          })
          yield* expectParity(materializer, journal)
          expect(
            (yield* inspectProgress(projectionDatabase, namespace))
              .map((row) => row.entryId)
              .sort(),
          ).toEqual(journalIdsBefore)

          const sibling = yield* inspectCharacterRows(
            projectionDatabase,
            siblingNamespace,
          )
          expect(sibling).toMatchObject([
            {
              rowKey: "character",
              payload: {
                _tag: "character",
                presence: { _tag: "removed" },
              },
            },
          ])
          expect(sortedIds(yield* journal.entries)).toEqual(journalIdsBefore)
          expect(
            sortedIds(yield* inspectPendingEntries(journal, remoteId)),
          ).toEqual(pendingBefore)
        }),
      ),
  )

  it.live("sibling character and account namespaces stay isolated", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projectionDatabase = uniqueDatabase("isolation-projection")
        const owner = yield* makeOwner(projectionDatabase)
        const foxJournal = yield* makeJournal(uniqueDatabase("fox-journal"))
        const wolfJournal = yield* makeJournal(uniqueDatabase("wolf-journal"))
        const fox = yield* makeCharacterProjection({
          owner,
          journal: foxJournal,
          characterId: "fox",
        })
        const wolf = yield* makeCharacterProjection({
          owner,
          journal: wolfJournal,
          characterId: "wolf",
        })
        yield* writeLocal(foxJournal, [
          CharacterRow.set(character({ id: "fox", name: "Fox" })),
          OutfitRow.set(outfit("fox", "same")),
        ])
        yield* writeLocal(wolfJournal, [
          CharacterRow.set(character({ id: "wolf", name: "Wolf" })),
          OutfitRow.set(outfit("wolf", "same")),
        ])
        yield* fox.apply
        yield* wolf.apply

        expect(
          normalized(
            yield* inspectCharacterRows(projectionDatabase, namespace),
          ),
        ).toEqual({
          presence: {
            _tag: "base",
            row: character({ id: "fox", name: "Fox" }),
          },
          outfits: [
            { characterId: "fox", id: outfit("fox", "same").id, name: "same" },
          ],
        })
        const wolfNamespace = String(storeIdFor("wolf"))
        expect(
          normalized(
            yield* inspectCharacterRows(projectionDatabase, wolfNamespace),
          ),
        ).toEqual({
          presence: {
            _tag: "base",
            row: character({ id: "wolf", name: "Wolf" }),
          },
          outfits: [
            {
              characterId: "wolf",
              id: outfit("wolf", "same").id,
              name: "same",
            },
          ],
        })
        const wolfMeta = yield* inspectMeta(projectionDatabase, wolfNamespace)

        yield* fox.rebuild
        expect(
          (yield* inspectCharacterRows(projectionDatabase, namespace))
            .map((row) => row.payload._tag)
            .sort(),
        ).toEqual(["character", "outfit"])
        expect(yield* inspectMeta(projectionDatabase, wolfNamespace)).toEqual(
          wolfMeta,
        )
        expect(
          (yield* inspectCharacterRows(projectionDatabase, wolfNamespace))
            .map((row) => row.payload._tag)
            .sort(),
        ).toEqual(["character", "outfit"])

        // Same physical namespace, different account database: no shared rows.
        const otherDatabase = uniqueDatabase("other-account")
        const otherOwner = yield* makeOwner(otherDatabase)
        const otherJournal = yield* makeJournal(uniqueDatabase("other-journal"))
        const other = yield* makeCharacterProjection({
          owner: otherOwner,
          journal: otherJournal,
          characterId: "fox",
        })
        yield* writeLocal(otherJournal, [
          CharacterRow.set(character({ name: "OtherAccount" })),
        ])
        yield* other.apply
        const characterPayload = (
          rows: ReadonlyArray<CharacterProjectionRow>,
        ) => rows.find((row) => row.payload._tag === "character")?.payload
        expect(
          characterPayload(
            yield* inspectCharacterRows(otherDatabase, namespace),
          ),
        ).toEqual({
          _tag: "character",
          presence: {
            _tag: "base",
            row: character({ name: "OtherAccount" }),
          },
        })
        expect(
          characterPayload(
            yield* inspectCharacterRows(projectionDatabase, namespace),
          ),
        ).toEqual({
          _tag: "character",
          presence: {
            _tag: "base",
            row: character({ id: "fox", name: "Fox" }),
          },
        })
      }),
    ),
  )

  it.live("rejects a store id bound to a different character", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { journal, owner } = yield* setup("binding")
        const exit = yield* Effect.exit(
          makeProjectionMaterializer({
            owner,
            journal,
            storeId: storeIdFor("wolf"),
            binding: {
              parse: characterIdFromStoreId,
              resourceKey: characterId,
            },
            controls: ProjectionControls,
            domain: CharacterProjectionDomain,
          }),
        )
        expect(Exit.isFailure(exit)).toBe(true)
        if (Exit.isFailure(exit)) {
          const error = Cause.findErrorOption(exit.cause)
          expect(
            error._tag === "Some" &&
              error.value instanceof ProjectionBindingError,
          ).toBe(true)
        }
      }),
    ),
  )

  it.live("stale apply cannot overwrite a newer peer commit", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const projectionDatabase = uniqueDatabase("stale-apply-projection")
        const journalDatabase = uniqueDatabase("stale-apply-journal")
        const ownerA = yield* makeOwner(projectionDatabase)
        const ownerB = yield* makeOwner(projectionDatabase)
        const journalA = yield* withFallbackLock(
          yield* makeJournal(journalDatabase),
        )
        const journalB = yield* withFallbackLock(
          yield* makeJournal(journalDatabase),
        )
        const entered = yield* Deferred.make<void>()
        const release = yield* Deferred.make<void>()
        const a = yield* makeProjectionMaterializer({
          owner: ownerA,
          journal: journalA,
          storeId,
          binding: { parse: characterIdFromStoreId, resourceKey: characterId },
          controls: ProjectionControls,
          domain: CharacterProjectionDomain,
        })
        const b = yield* makeProjectionMaterializer({
          owner: ownerB,
          journal: journalB,
          storeId,
          binding: { parse: characterIdFromStoreId, resourceKey: characterId },
          controls: ProjectionControls,
          domain: gatedDomain(entered, release),
        })

        yield* writeLocal(journalA, [
          CharacterRow.set(character({ name: "First" })),
        ])
        const bFiber = yield* b.apply.pipe(Effect.forkScoped)
        yield* Deferred.await(entered)

        yield* writeLocal(journalA, [
          CharacterRow.set(character({ name: "Second" })),
        ])
        expect((yield* a.apply).revision).toBe(1)

        yield* Deferred.succeed(release, undefined)
        const bResult = yield* Fiber.join(bFiber)
        expect(bResult).toMatchObject({ revision: 1, appliedEntries: 0 })

        expect(
          normalized(yield* inspectCharacterRows(projectionDatabase, namespace))
            .presence,
        ).toEqual({
          _tag: "base",
          row: character({ name: "Second" }),
        })
        expect(
          (yield* inspectProgress(projectionDatabase, namespace))
            .map((row) => row.entryId)
            .sort(),
        ).toEqual(sortedIds(yield* journalA.entries))
      }),
    ),
  )

  it.live(
    "stale rebuild loses the revision CAS to a newer apply and retries",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projectionDatabase = uniqueDatabase("stale-rebuild-projection")
          const journalDatabase = uniqueDatabase("stale-rebuild-journal")
          const ownerA = yield* makeOwner(projectionDatabase)
          const ownerB = yield* makeOwner(projectionDatabase)
          const journalA = yield* withFallbackLock(
            yield* makeJournal(journalDatabase),
          )
          const journalB = yield* withFallbackLock(
            yield* makeJournal(journalDatabase),
          )
          const entered = yield* Deferred.make<void>()
          const release = yield* Deferred.make<void>()
          const a = yield* makeProjectionMaterializer({
            owner: ownerA,
            journal: journalA,
            storeId,
            binding: {
              parse: characterIdFromStoreId,
              resourceKey: characterId,
            },
            controls: ProjectionControls,
            domain: CharacterProjectionDomain,
          })
          const b = yield* makeProjectionMaterializer({
            owner: ownerB,
            journal: journalB,
            storeId,
            binding: {
              parse: characterIdFromStoreId,
              resourceKey: characterId,
            },
            controls: ProjectionControls,
            domain: gatedDomain(entered, release),
          })

          yield* writeLocal(journalA, [
            CharacterRow.set(character({ name: "First" })),
          ])
          expect((yield* a.apply).revision).toBe(1)

          const bFiber = yield* b.rebuild.pipe(Effect.forkScoped)
          yield* Deferred.await(entered)

          yield* writeLocal(journalA, [
            CharacterRow.set(character({ name: "Second" })),
          ])
          expect((yield* a.apply).revision).toBe(2)

          yield* Deferred.succeed(release, undefined)
          const bResult = yield* Fiber.join(bFiber)
          expect(bResult).toMatchObject({ rebuilt: true, revision: 3 })

          expect(
            normalized(
              yield* inspectCharacterRows(projectionDatabase, namespace),
            ).presence,
          ).toEqual({
            _tag: "base",
            row: character({ name: "Second" }),
          })
          expect(
            (yield* inspectProgress(projectionDatabase, namespace))
              .map((row) => row.entryId)
              .sort(),
          ).toEqual(sortedIds(yield* journalA.entries))
          expect(
            yield* inspectMeta(projectionDatabase, namespace),
          ).toMatchObject({ revision: 3 })
        }),
      ),
  )
})
