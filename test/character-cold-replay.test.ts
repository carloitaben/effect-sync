import { expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { SchemaBinary } from "effect/encoding"
import { EventJournal, EventLog, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Queue from "effect/Queue"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import * as Y from "yjs"
import {
  CharacterDocumentCompaction,
  CharacterDocumentUpdated,
} from "../src/character/Character.ts"
import {
  inspectPendingEntries,
  makeAppliedEntries,
  makeJournalReplay,
} from "../src/replication/JournalReplay.ts"
import * as Replica from "../src/replication/Replica.ts"
import { replicaAddressForDatabase } from "../src/replication/ReplicaPlatform.ts"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"

const config = { userId: "cold-replay", characterId: "fox" }

const localPlatform = (journal: EventJournal.EventJournal["Service"]) =>
  Effect.gen(function* () {
    const persistentContext = yield* Layer.build(KeyValueStore.layerMemory)
    const sessionContext = yield* Layer.build(KeyValueStore.layerMemory)
    const persistent = Context.get(
      persistentContext,
      KeyValueStore.KeyValueStore,
    )
    const session = Context.get(sessionContext, KeyValueStore.KeyValueStore)
    const hints = yield* Queue.dropping<void>(1)
    return {
      platform: {
        resolveAddress: replicaAddressForDatabase,
        journal: () => Layer.succeed(EventJournal.EventJournal, journal),
        persistent: Layer.succeed(KeyValueStore.KeyValueStore, persistent),
        session: Layer.succeed(KeyValueStore.KeyValueStore, session),
        recoveryHints: Stream.fromQueue(hints),
        withIdentityLock: <A, E>(
          _account: string,
          effect: Effect.Effect<A, E>,
        ) => effect,
        registerIdentity: () => Effect.void,
        remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
      } satisfies CharacterReplica.ReplicaPlatform,
      signal: () => Queue.offer(hints, undefined),
    }
  })

const encodedUpdate = (update: Uint8Array) =>
  Schema.encodeUnknownEffect(SchemaBinary.toCodec(CharacterDocumentUpdated))({
    characterId: config.characterId,
    update,
  })

const open = (
  definition: typeof CharacterReplica.definition,
  platform: CharacterReplica.ReplicaPlatform,
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const opened = yield* Replica.open(definition, config, platform).pipe(
      Scope.provide(scope),
    )
    const services = Context.get(
      opened.context,
      CharacterReplica.CharacterReplicaService,
    )
    return {
      ...opened,
      scope,
      doc: services.doc,
      docStats: services.docStats,
    }
  })

it.live(
  "cold replay merges Yjs updates without replacing pending journal entries",
  () =>
    Effect.gen(function* () {
      const source = new Y.Doc()
      source.getText("bio").insert(0, "cold ")
      const firstUpdate = Y.encodeStateAsUpdate(source)
      const stateVector = Y.encodeStateVector(source)
      source.getText("bio").insert(5, "replay")
      const secondUpdate = Y.encodeStateAsUpdate(source, stateVector)
      const afterSecond = Y.encodeStateVector(source)
      source.getText("bio").insert(11, "!")
      const thirdUpdate = Y.encodeStateAsUpdate(source, afterSecond)
      source.destroy()

      const journal = yield* EventJournal.makeMemory
      for (const update of [firstUpdate, secondUpdate]) {
        const payload = yield* encodedUpdate(update)
        yield* journal.write({
          event: "CharacterDocumentUpdated.v1",
          primaryKey: config.characterId,
          payload,
          effect: () => Effect.void,
        })
      }
      const originals = yield* journal.entries
      expect(originals).toHaveLength(2)
      const pendingRemote = EventJournal.makeRemoteIdUnsafe()
      const originalPending = yield* inspectPendingEntries(
        journal,
        pendingRemote,
      )
      const rawEnvironment = yield* localPlatform(journal)
      const coldEnvironment = yield* localPlatform(journal)
      const { coldReplayCompaction: _coldReplayCompaction, ...rawDefinition } =
        CharacterReplica.definition
      const raw = yield* open(rawDefinition, rawEnvironment.platform)
      const cold = yield* open(
        CharacterReplica.definition,
        coldEnvironment.platform,
      )

      expect((yield* raw.docStats).applied).toBe(2)
      expect((yield* cold.docStats).applied).toBe(1)
      expect(raw.doc.getText("bio").toJSON()).toBe("cold replay")
      expect(cold.doc.getText("bio").toJSON()).toBe("cold replay")
      expect(cold.registry.compactors.has("CharacterDocumentUpdated.v1")).toBe(
        false,
      )
      expect(
        (yield* journal.entries).map((entry) => entry.idString).sort(),
      ).toEqual(originals.map((entry) => entry.idString).sort())
      expect(
        (yield* inspectPendingEntries(journal, pendingRemote))
          .map((entry) => entry.idString)
          .sort(),
      ).toEqual(originalPending.map((entry) => entry.idString).sort())

      const rawRefreshed = yield* Stream.runHead(
        Context.get(
          raw.context,
          CharacterReplica.CharacterReplicaService,
        ).docStatsChanges.pipe(Stream.filter((stats) => stats.applied >= 3)),
      ).pipe(Effect.forkScoped)
      const coldRefreshed = yield* Stream.runHead(
        Context.get(
          cold.context,
          CharacterReplica.CharacterReplicaService,
        ).docStatsChanges.pipe(Stream.filter((stats) => stats.applied >= 2)),
      ).pipe(Effect.forkScoped)
      const thirdPayload = yield* encodedUpdate(thirdUpdate)
      yield* journal.write({
        event: "CharacterDocumentUpdated.v1",
        primaryKey: config.characterId,
        payload: thirdPayload,
        effect: () => Effect.void,
      })
      const afterThird = yield* journal.entries
      yield* rawEnvironment.signal()
      yield* coldEnvironment.signal()
      yield* Fiber.join(rawRefreshed)
      yield* Fiber.join(coldRefreshed)
      expect((yield* raw.docStats).applied).toBe(3)
      expect((yield* cold.docStats).applied).toBe(2)
      expect(cold.doc.getText("bio").toJSON()).toBe("cold replay!")
      expect(
        originals.every((original) =>
          afterThird.some((entry) => entry.idString === original.idString),
        ),
      ).toBe(true)
      expect(
        (yield* inspectPendingEntries(journal, pendingRemote))
          .map((entry) => entry.idString)
          .sort(),
      ).toEqual(afterThird.map((entry) => entry.idString).sort())

      yield* Scope.close(cold.scope, Exit.void)
      yield* Scope.close(raw.scope, Exit.void)
      const restarted = yield* open(
        CharacterReplica.definition,
        coldEnvironment.platform,
      )
      expect((yield* restarted.docStats).applied).toBe(1)
      expect(restarted.doc.getText("bio").toJSON()).toBe("cold replay!")
      expect(
        (yield* inspectPendingEntries(journal, pendingRemote))
          .map((entry) => entry.idString)
          .sort(),
      ).toEqual(afterThird.map((entry) => entry.idString).sort())
      yield* Scope.close(restarted.scope, Exit.void)
    }),
)

it.live(
  "never tracks a synthetic Yjs cold-view entry as a journal source",
  () =>
    Effect.gen(function* () {
      const source = new Y.Doc()
      source.getText("bio").insert(0, "synthetic ")
      const firstUpdate = Y.encodeStateAsUpdate(source)
      const stateVector = Y.encodeStateVector(source)
      source.getText("bio").insert(10, "view")
      const secondUpdate = Y.encodeStateAsUpdate(source, stateVector)
      source.destroy()

      const journal = yield* EventJournal.makeMemory
      for (const update of [firstUpdate, secondUpdate]) {
        const payload = yield* encodedUpdate(update)
        yield* journal.write({
          event: "CharacterDocumentUpdated.v1",
          primaryKey: config.characterId,
          payload,
          effect: () => Effect.void,
        })
      }
      const originalEntries = yield* journal.entries
      const pendingRemote = EventJournal.makeRemoteIdUnsafe()
      const pendingEntries = yield* inspectPendingEntries(
        journal,
        pendingRemote,
      )
      const registryContext = yield* Layer.build(EventLog.layerRegistry)
      const registry = Context.get(registryContext, EventLog.Registry)
      yield* Layer.build(
        CharacterDocumentCompaction.pipe(
          Layer.provide(Layer.succeed(EventLog.Registry, registry)),
        ),
      )
      const applied = makeAppliedEntries()
      const replayed: Array<EventJournal.Entry> = []
      yield* makeJournalReplay(
        "character-synthetic-cold-replay",
        journal,
        applied,
        (entry) => Effect.sync(() => replayed.push(entry)),
        (effect) => effect,
        undefined,
        undefined,
        "character cold replay failed",
        registry.compactors,
      )
      expect(replayed).toHaveLength(1)
      const [synthetic] = replayed
      expect(synthetic).toBeDefined()
      expect(
        originalEntries.some((entry) => entry.idString === synthetic?.idString),
      ).toBe(false)
      expect(originalEntries.every((entry) => applied.has(entry))).toBe(true)
      if (synthetic !== undefined) expect(applied.has(synthetic)).toBe(false)
      expect(
        (yield* journal.entries).map((entry) => entry.idString).sort(),
      ).toEqual(originalEntries.map((entry) => entry.idString).sort())
      expect(
        (yield* inspectPendingEntries(journal, pendingRemote))
          .map((entry) => entry.idString)
          .sort(),
      ).toEqual(pendingEntries.map((entry) => entry.idString).sort())
    }),
)
