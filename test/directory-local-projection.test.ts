import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Effect from "effect/Effect"
import { Base64, SchemaBinary } from "effect/encoding"
import { EventJournal, EventLog, EventLogEncryption } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Schema from "effect/Schema"
import { CharacterRow } from "../src/character/Character.ts"
import {
  identityStorageKey,
  journalDatabase,
  StoredIdentityDecodeError,
} from "../src/character/CharacterReplica.ts"
import {
  type LocalProjectionPlatform,
  LocalProjectionError,
  makePendingScalarReader,
} from "../src/directory/LocalProjection.ts"
import { resolveReplicaAddress } from "../src/replication/ReplicaPlatform.ts"

const account = { serverUrl: "http://localhost:1", userId: "alice" }
const characterId = "fox"
const database = journalDatabase({ userId: account.userId, characterId })
const address = resolveReplicaAddress(database, account)

const encodeCharacter = Schema.encodeSync(
  SchemaBinary.toCodec(CharacterRow.payload),
)

const memoryStorage = () => {
  const values = new Map<string, string>()
  const service = KeyValueStore.makeStringOnly({
    get: (key) => Effect.sync(() => values.get(key)),
    set: (key, value) => Effect.sync(() => void values.set(key, value)),
    remove: (key) => Effect.sync(() => void values.delete(key)),
    clear: Effect.sync(() => values.clear()),
    size: Effect.sync(() => values.size),
    keys: Effect.sync(() => [...values.keys()]),
  })
  return {
    values,
    service,
    layer: Layer.succeed(KeyValueStore.KeyValueStore, service),
  }
}

const fixture = (withIdentity = true) =>
  Effect.gen(function* () {
    const storage = memoryStorage()
    if (withIdentity) {
      const identity = yield* EventLog.makeIdentity
      yield* storage.service.set(
        identityStorageKey(account.userId),
        EventLog.encodeIdentityString(identity),
      )
    }
    const journals = new Map<string, EventJournal.EventJournal["Service"]>()
    const journalFor = (database: string) =>
      Effect.gen(function* () {
        const current = journals.get(database)
        if (current !== undefined) return current
        const journal = yield* EventJournal.makeMemory
        journals.set(database, journal)
        return journal
      })
    const journal = yield* journalFor(address.database)
    let journalLayerCalls = 0
    const platform: LocalProjectionPlatform = {
      persistent: storage.layer,
      journal: (database) => {
        journalLayerCalls++
        return Layer.effect(EventJournal.EventJournal, journalFor(database))
      },
    }
    return {
      storage,
      journal,
      journalFor,
      platform,
      journalLayerCalls: () => journalLayerCalls,
    }
  }).pipe(Effect.provide(EventLogEncryption.layerSubtle))

const writeCharacter = (journal: EventJournal.EventJournal["Service"]) =>
  journal.write({
    event: CharacterRow.tag,
    primaryKey: characterId,
    payload: encodeCharacter(
      CharacterRow.set({
        id: characterId,
        name: "Fox",
        species: "red fox",
        status: "draft",
        isArchived: false,
      }).payload,
    ),
    effect: () => Effect.void,
  })

const writeDocument = (journal: EventJournal.EventJournal["Service"]) =>
  journal.write({
    event: "CharacterDocumentUpdated.v1",
    primaryKey: characterId,
    payload: new Uint8Array([0, 0]),
    effect: () => Effect.void,
  })

const remoteId = Schema.decodeUnknownSync(EventJournal.RemoteId)(
  new Uint8Array(16),
)

describe("active character pending-scalar reader", () => {
  it.live(
    "does not open a journal or create an identity when none is cached",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const f = yield* fixture(false)
          const reader = yield* makePendingScalarReader(account, f.platform)

          expect(yield* reader.read(characterId)).toBe(false)
          expect(f.journalLayerCalls()).toBe(0)
          expect(f.storage.values.has(identityStorageKey(account.userId))).toBe(
            false,
          )
        }),
      ),
  )

  it.live(
    "reports scalar upload status without advancing the native checkpoint",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const f = yield* fixture()
          yield* writeCharacter(f.journal)
          yield* writeDocument(f.journal)
          yield* f.storage.service.set(
            address.remoteIdKey,
            Base64.encode(remoteId),
          )
          const reader = yield* makePendingScalarReader(account, f.platform)

          const before = yield* f.journal.entries
          const checkpointBefore = yield* f.journal.nextRemoteSequence(remoteId)
          const pending = yield* reader.read(characterId)
          const repeated = yield* reader.read(characterId)
          const afterRead = yield* f.journal.entries
          const checkpointAfter = yield* f.journal.nextRemoteSequence(remoteId)
          expect(afterRead).toEqual(before)
          expect(repeated).toBe(pending)
          expect(checkpointAfter).toBe(checkpointBefore)
          expect(pending).toBe(true)

          yield* f.journal.withRemoteUncommited(remoteId, () =>
            Effect.succeed(undefined),
          )
          expect(yield* reader.read(characterId)).toBe(false)

          yield* writeDocument(f.journal)
          expect(yield* reader.read(characterId)).toBe(false)
        }),
      ),
  )

  it.live(
    "a reader created before identity storage appears sees the later identity",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const f = yield* fixture(false)
          const reader = yield* makePendingScalarReader(account, f.platform)

          expect(yield* reader.read(characterId)).toBe(false)
          expect(f.journalLayerCalls()).toBe(0)

          const identity = yield* EventLog.makeIdentity.pipe(
            Effect.provide(EventLogEncryption.layerSubtle),
          )
          const encodedIdentity = EventLog.encodeIdentityString(identity)
          yield* f.storage.service.set(
            identityStorageKey(account.userId),
            encodedIdentity,
          )
          yield* writeCharacter(f.journal)

          expect(yield* reader.read(characterId)).toBe(true)
          expect(f.journalLayerCalls()).toBe(1)
          expect(f.storage.values.get(identityStorageKey(account.userId))).toBe(
            encodedIdentity,
          )
        }),
      ),
  )

  it.live("fails typed when an existing identity is corrupt", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const f = yield* fixture(false)
        yield* f.storage.service.set(identityStorageKey(account.userId), "bad")

        const reader = yield* makePendingScalarReader(account, f.platform)
        const result = yield* Effect.exit(reader.read(characterId))
        expect(Exit.isFailure(result)).toBe(true)
        if (Exit.isFailure(result)) {
          const error = Cause.findErrorOption(result.cause)
          expect(Option.isSome(error)).toBe(true)
          if (Option.isSome(error)) {
            expect(error.value).toBeInstanceOf(StoredIdentityDecodeError)
          }
        }
        expect(f.journalLayerCalls()).toBe(0)
      }),
    ),
  )

  it.live("propagates native storage failures", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let journalLayerCalls = 0
        const journal = yield* EventJournal.makeMemory
        const platform: LocalProjectionPlatform = {
          persistent: Layer.succeed(
            KeyValueStore.KeyValueStore,
            KeyValueStore.makeStringOnly({
              get: () =>
                Effect.fail(
                  new KeyValueStore.KeyValueStoreError({
                    method: "get",
                    message: "storage denied",
                  }),
                ),
              set: () => Effect.void,
              remove: () => Effect.void,
              clear: Effect.void,
              size: Effect.succeed(0),
              keys: Effect.succeed([]),
            }),
          ),
          journal: () => {
            journalLayerCalls++
            return Layer.succeed(EventJournal.EventJournal, journal)
          },
        }

        const reader = yield* makePendingScalarReader(account, platform)
        const result = yield* Effect.exit(reader.read(characterId))
        expect(Exit.isFailure(result)).toBe(true)
        if (Exit.isFailure(result)) {
          const error = Cause.findErrorOption(result.cause)
          expect(Option.isSome(error)).toBe(true)
          if (Option.isSome(error)) {
            expect(error.value).toBeInstanceOf(KeyValueStore.KeyValueStoreError)
          }
        }
        expect(journalLayerCalls).toBe(0)
      }),
    ),
  )

  it.live(
    "uses the server-scoped journal and remote-id checkpoint for pending inspection",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const f = yield* fixture()
          const otherAccount = {
            serverUrl: "http://localhost:2",
            userId: account.userId,
          }
          const otherAddress = resolveReplicaAddress(database, otherAccount)
          const otherJournal = yield* f.journalFor(otherAddress.database)
          const otherRemoteId = Schema.decodeUnknownSync(EventJournal.RemoteId)(
            new Uint8Array(16).fill(1),
          )
          yield* writeCharacter(f.journal)
          yield* writeCharacter(otherJournal)
          yield* otherJournal.withRemoteUncommited(otherRemoteId, () =>
            Effect.succeed(undefined),
          )
          yield* f.storage.service.set(
            address.remoteIdKey,
            Base64.encode(remoteId),
          )
          yield* f.storage.service.set(
            otherAddress.remoteIdKey,
            Base64.encode(otherRemoteId),
          )

          const localReader = yield* makePendingScalarReader(
            account,
            f.platform,
          )
          const otherReader = yield* makePendingScalarReader(
            otherAccount,
            f.platform,
          )
          const [local, other] = yield* Effect.all([
            localReader.read(characterId),
            otherReader.read(characterId),
          ])

          expect(local).toBe(true)
          expect(other).toBe(false)
          expect(address.database).not.toBe(otherAddress.database)
          expect(address.remoteIdKey).not.toBe(otherAddress.remoteIdKey)
        }),
      ),
  )

  it.live(
    "treats rows without a remote id as unconfirmed and reports a corrupt id",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const f = yield* fixture()
          yield* writeCharacter(f.journal)
          const reader = yield* makePendingScalarReader(account, f.platform)

          expect(yield* reader.read(characterId)).toBe(true)

          yield* f.storage.service.set(address.remoteIdKey, "not-base64!")
          const corrupted = yield* Effect.exit(reader.read(characterId))
          expect(Exit.isFailure(corrupted)).toBe(true)
          if (Exit.isFailure(corrupted)) {
            const error = Cause.findErrorOption(corrupted.cause)
            expect(Option.isSome(error)).toBe(true)
            if (
              Option.isSome(error) &&
              error.value instanceof LocalProjectionError
            ) {
              expect(error.value.operation).toBe("remote-id")
            }
          }
        }),
      ),
  )
})
