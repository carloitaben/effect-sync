import { expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Deferred from "effect/Deferred"
import * as Effect from "effect/Effect"
import { SchemaBinary } from "effect/encoding"
import { EventJournal, EventLog, EventLogRemote } from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Queue from "effect/Queue"
import * as Ref from "effect/Ref"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import { vi } from "vitest"
import * as Y from "yjs"
import {
  CharacterDocumentCompaction,
  CharacterDocumentUpdated,
  CharacterRow,
  ReadCharacter,
  UpdateCharacterDocument,
  storeIdFor,
  WriteCharacter,
} from "../src/character/Character.ts"
import * as CharacterHandlers from "../src/character/CharacterHandlers.ts"
import * as CharacterReplica from "../src/character/CharacterReplica.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import {
  inspectPendingEntries,
  makeAppliedEntries,
  makeJournalReplay,
  replayOnly,
} from "../src/replication/JournalReplay.ts"
import { replicaAddressForDatabase } from "../src/replication/ReplicaPlatform.ts"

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
    const registry = yield* Deferred.make<EventLog.Registry["Service"]>()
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
        remote: () =>
          Layer.effect(
            EventLogRemote.EventLogRemote,
            Effect.flatMap(EventLog.Registry, (value) =>
              Deferred.succeed(registry, value),
            ).pipe(Effect.andThen(Effect.never)),
          ),
      } satisfies CharacterReplica.ReplicaPlatform,
      signal: () => Queue.offer(hints, undefined),
      remoteRegistry: Deferred.await(registry),
    }
  })

const encodedUpdate = (update: Uint8Array) =>
  Schema.encodeUnknownEffect(SchemaBinary.toCodec(CharacterDocumentUpdated))({
    characterId: config.characterId,
    update,
  })

const open = (platform: CharacterReplica.ReplicaPlatform, cold = true) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const owner = CharacterReplica.owner(
      Layer.succeed(BrowserReplica.Owner, { userId: config.userId, platform }),
      config.characterId,
    )
    const bound = cold
      ? owner
      : Layer.effect(
          BrowserReplica.BoundOwner,
          Effect.map(
            BrowserReplica.BoundOwner,
            ({
              account,
              config: { coldReplayCompaction: _omit, ...config },
            }) => ({
              account,
              config,
            }),
          ),
        ).pipe(Layer.provide(owner))
    const context = yield* Layer.buildWithScope(
      CharacterReplica.layerMemory(bound, config.characterId),
      scope,
    )
    return { ...Context.get(context, CharacterReplica.Local), context, scope }
  })

it.live("does not bootstrap over a row applied during initialization", () =>
  Effect.gen(function* () {
    const journal = yield* EventJournal.makeMemory
    const environment = yield* localPlatform(journal)
    const replica = yield* open(environment.platform)
    const projection = Context.get(
      replica.context,
      CharacterHandlers.Projection,
    )
    const inside = yield* Deferred.make<void>()
    const allowRelease = yield* Deferred.make<void>()
    const allowReturn = yield* Deferred.make<void>()
    const realPermit = projection.initializationLock.withPermit.bind(
      projection.initializationLock,
    )
    const spy = vi
      .spyOn(projection.initializationLock, "withPermit")
      .mockImplementationOnce((body) =>
        realPermit(
          body.pipe(
            Effect.tap(() => Deferred.succeed(inside, undefined)),
            Effect.tap(() => Deferred.await(allowRelease)),
          ),
        ).pipe(Effect.tap(() => Deferred.await(allowReturn))),
      )
    const live = {
      id: config.characterId,
      name: "Live",
      species: "fox",
      status: "active" as const,
      isArchived: false,
    }
    const space = yield* Context.get(
      replica.context,
      BrowserReplica.Service,
    ).space(storeIdFor(config.characterId))
    const write = yield* Effect.forkScoped(
      space.mutate(WriteCharacter, CharacterRow.set(live).payload),
      { startImmediately: true },
    )
    yield* Deferred.await(inside)
    const bootstrap = yield* Effect.forkScoped(
      replica.bootstrapIfUninitialized({ ...live, name: "Stale" }),
      { startImmediately: true },
    )
    yield* Deferred.succeed(allowRelease, undefined)
    const bootstrapped = yield* Fiber.join(bootstrap)
    yield* Deferred.succeed(allowReturn, undefined)
    yield* Fiber.join(write)
    expect(bootstrapped).toBe(false)
    expect(
      Option.getOrNull(yield* space.query(ReadCharacter, undefined)),
    ).toEqual(live)
    spy.mockRestore()
    yield* Scope.close(replica.scope, Exit.void)
  }),
)

it.live("flushes captured document updates before closing the journal", () =>
  Effect.gen(function* () {
    const journal = yield* EventJournal.makeMemory
    const environment = yield* localPlatform(journal)
    let closed = false
    const guardedJournal = EventJournal.EventJournal.of({
      ...journal,
      writeMany: (options) =>
        Effect.suspend(() =>
          closed
            ? Effect.die(new Error("write after journal close"))
            : journal.writeMany(options),
        ),
    })
    const platform = {
      ...environment.platform,
      journal: () =>
        Layer.effect(
          EventJournal.EventJournal,
          Effect.acquireRelease(Effect.succeed(guardedJournal), () =>
            Effect.sync(() => {
              closed = true
            }),
          ),
        ),
    }
    const replica = yield* open(platform)
    replica.doc.getText("bio").insert(0, "persist on close")
    yield* Scope.close(replica.scope, Exit.void)
    expect(closed).toBe(true)
    expect(yield* journal.entries).toHaveLength(1)
  }),
)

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
      const raw = yield* open(rawEnvironment.platform, false)
      const cold = yield* open(coldEnvironment.platform)

      expect((yield* raw.docStats).applied).toBe(2)
      expect((yield* cold.docStats).applied).toBe(1)
      expect(raw.doc.getText("bio").toJSON()).toBe("cold replay")
      expect(cold.doc.getText("bio").toJSON()).toBe("cold replay")
      const remoteRegistry = yield* coldEnvironment.remoteRegistry
      expect(remoteRegistry.compactors.has("CharacterDocumentUpdated.v1")).toBe(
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
        raw.docStatsChanges.pipe(Stream.filter((stats) => stats.applied >= 3)),
      ).pipe(Effect.forkScoped)
      const coldRefreshed = yield* Stream.runHead(
        cold.docStatsChanges.pipe(Stream.filter((stats) => stats.applied >= 2)),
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
      const restarted = yield* open(coldEnvironment.platform)
      expect((yield* restarted.docStats).applied).toBe(1)
      expect(restarted.doc.getText("bio").toJSON()).toBe("cold replay!")
      expect(
        (yield* inspectPendingEntries(journal, pendingRemote))
          .map((entry) => entry.idString)
          .sort(),
      ).toEqual(afterThird.map((entry) => entry.idString).sort())

      expect(restarted.doc).not.toBe(cold.doc)
      const persisted = yield* Stream.runHead(
        restarted.docStatsChanges.pipe(
          Stream.filter((stats) => stats.persisted === 1),
        ),
      ).pipe(Effect.forkScoped)
      restarted.doc.getText("bio").insert(12, " Again.")
      yield* Fiber.join(persisted)
      const restartedStats = yield* restarted.docStats
      expect(restartedStats).toMatchObject({
        captured: 1,
        persisted: 1,
        pendingDurable: 0,
      })
      const finalEntries = yield* journal.entries
      expect(finalEntries).toHaveLength(4)
      yield* Scope.close(restarted.scope, Exit.void)

      const final = yield* open(coldEnvironment.platform)
      expect(final.doc.getText("bio").toJSON()).toBe("cold replay! Again.")
      expect((yield* final.docStats).applied).toBe(1)
      yield* Scope.close(final.scope, Exit.void)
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

it.live(
  "persistent replay selection skips structured rows and marks only document sources",
  () =>
    Effect.gen(function* () {
      const source = new Y.Doc()
      source.getText("bio").insert(0, "selected ")
      const updates: Array<Uint8Array> = [Y.encodeStateAsUpdate(source)]
      for (const text of ["replay", "!"]) {
        const vector = Y.encodeStateVector(source)
        source.getText("bio").insert(9, text)
        updates.push(Y.encodeStateAsUpdate(source, vector))
      }
      const nextVector = Y.encodeStateVector(source)
      source.getText("bio").insert(16, " more")
      const fourth = Y.encodeStateAsUpdate(source, nextVector)
      source.destroy()

      const row = {
        id: config.characterId,
        name: "Cold",
        species: "fox",
        status: "active" as const,
        isArchived: false,
      }
      const journal = yield* EventJournal.makeMemory
      for (const name of ["first", "second", "third"]) {
        const payload = yield* Schema.encodeUnknownEffect(
          SchemaBinary.toCodec(CharacterRow.payload),
        )(CharacterRow.set({ ...row, name }).payload)
        yield* journal.write({
          event: CharacterRow.tag,
          primaryKey: row.id,
          payload,
          effect: () => Effect.void,
        })
      }
      for (const update of updates) {
        yield* journal.write({
          event: UpdateCharacterDocument.name,
          primaryKey: config.characterId,
          payload: yield* encodedUpdate(update),
          effect: () => Effect.void,
        })
      }
      const originals = yield* journal.entries

      const registryContext = yield* Layer.build(EventLog.layerRegistry)
      const registry = Context.get(registryContext, EventLog.Registry)
      yield* Layer.build(
        CharacterDocumentCompaction.pipe(
          Layer.provide(Layer.succeed(EventLog.Registry, registry)),
        ),
      )
      const rowCompactions = yield* Ref.make(0)
      const compactors = new Map(registry.compactors)
      compactors.set(CharacterRow.tag, {
        events: new Set([CharacterRow.tag]),
        remote: true,
        effect: ({ entries, write }) =>
          Ref.update(rowCompactions, (seen) => seen + 1).pipe(
            Effect.andThen(
              Effect.forEach(entries, (entry) => write(entry), {
                discard: true,
              }),
            ),
          ),
      })

      const applied = makeAppliedEntries()
      const replayed: Array<EventJournal.Entry> = []
      const coordinator = yield* makeJournalReplay(
        "character-selected-cold-replay",
        journal,
        applied,
        (entry) => Effect.sync(() => replayed.push(entry)),
        (effect) => effect,
        undefined,
        undefined,
        "character selected cold replay failed",
        compactors,
        replayOnly([UpdateCharacterDocument.name]),
      )
      const rowEntries = originals.filter(
        (entry) => entry.event === CharacterRow.tag,
      )
      const documentEntries = originals.filter(
        (entry) => entry.event === UpdateCharacterDocument.name,
      )
      expect(rowEntries).toHaveLength(3)
      expect(documentEntries).toHaveLength(3)
      expect(yield* Ref.get(rowCompactions)).toBe(0)
      expect(replayed).toHaveLength(1)
      const [synthetic] = replayed
      expect(synthetic?.event).toBe(UpdateCharacterDocument.name)
      expect(
        originals.some((entry) => entry.idString === synthetic?.idString),
      ).toBe(false)
      expect(documentEntries.every((entry) => applied.has(entry))).toBe(true)
      expect(rowEntries.every((entry) => !applied.has(entry))).toBe(true)
      if (synthetic !== undefined) expect(applied.has(synthetic)).toBe(false)

      // A later document append replays once; rows stay out of replay.
      const appended = yield* journal.write({
        event: UpdateCharacterDocument.name,
        primaryKey: config.characterId,
        payload: yield* encodedUpdate(fourth),
        effect: (entry) => Effect.succeed(entry),
      })
      coordinator.signal()
      yield* Effect.yieldNow
      coordinator.signal()
      yield* Effect.yieldNow
      expect(replayed.map((entry) => entry.idString)).toEqual([
        synthetic?.idString,
        appended.idString,
      ])
      expect(applied.has(appended)).toBe(true)
      expect(yield* Ref.get(rowCompactions)).toBe(0)
      expect(rowEntries.every((entry) => !applied.has(entry))).toBe(true)
    }),
)
