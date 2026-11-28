import { RegistryProvider } from "@effect/atom-react"
import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal, EventLogRemote } from "effect/eventlog"
import * as Layer from "effect/Layer"
import { Atom } from "effect/reactivity"
import { AtomRegistry } from "effect/reactivity"
import * as AsyncResult from "effect/reactivity/AsyncResult"
import { RpcClient, RpcSerialization } from "effect/rpc"
import { createElement } from "react"
import { renderToStaticMarkup } from "react-dom/server"
import * as CharacterReplica from "../src/sync/CharacterReplica.ts"
import {
  type AccountKey,
  accountKey,
  makeReplicaAtoms,
  replicaKey,
  useReplicaState,
} from "../src/sync/ReplicaRuntime.ts"
import { check, eventually } from "./harness.ts"

const serverUrl = "http://localhost:1"

const memoryStorage = (): CharacterReplica.SyncStorage => {
  const values = new Map<string, string>()
  return {
    getItem: (key) => values.get(key) ?? null,
    setItem: (key, value) => void values.set(key, value),
    removeItem: (key) => void values.delete(key),
  }
}

const protocolLayer = Layer.effect(
  RpcClient.Protocol,
  RpcClient.Protocol.make(() =>
    Effect.gen(function* () {
      const serialization = yield* RpcSerialization.RpcSerialization
      return {
        send: () => Effect.void,
        supportsAck: false,
        supportsTransferables: false,
        codecFor: serialization.codecFor,
      }
    }),
  ),
).pipe(Layer.provide(RpcSerialization.layerSchemaBinary()))

/**
 * A local-only platform: journals are durable per database in this test, the
 * remote never completes, and no server is involved. Scope finalizers remain
 * the real CharacterReplica/Bridge ones.
 */
const localPlatform = (options?: { readonly failingIdentity?: boolean }) => {
  const journals = new Map<string, EventJournal.EventJournal["Service"]>()
  const journalFor = (database: string) => {
    const existing = journals.get(database)
    if (existing !== undefined) return existing
    const created = Effect.runSync(EventJournal.makeMemory)
    journals.set(database, created)
    return created
  }
  const platform: CharacterReplica.ReplicaPlatform = {
    journal: (database) =>
      Layer.succeed(EventJournal.EventJournal, journalFor(database)),
    remote: () => Layer.effect(EventLogRemote.EventLogRemote, Effect.never),
    registerIdentity: () =>
      options?.failingIdentity === true
        ? Effect.die(new Error("session expired"))
        : Effect.void,
    persistent: memoryStorage(),
    session: memoryStorage(),
  }
  return {
    ...platform,
    protocol: () => protocolLayer,
  }
}

const waitReplica = <A>(
  registry: AtomRegistry.AtomRegistry,
  atom: Atom.Atom<AsyncResult.AsyncResult<A, unknown>>,
) =>
  eventually(
    Effect.gen(function* () {
      const result = registry.get(atom)
      if (!AsyncResult.isSuccess(result)) {
        return yield* Effect.fail(new Error("replica is not ready"))
      }
      return result.value
    }),
  )

const entryCount = (replica: CharacterReplica.Replica) =>
  Effect.map(replica.entries, (entries) => entries.length)

const waitDestroyed = (doc: import("yjs").Doc) =>
  eventually(
    check(() => expect(doc.isDestroyed).toBe(true)),
    2000,
  )

const disposeRegistry = (registry: AtomRegistry.AtomRegistry) =>
  Effect.sync(() => registry.dispose())

function ReplicaStateProbe() {
  const result = useReplicaState({
    serverUrl,
    userId: "alice",
    characterId: "fox",
  })
  return createElement("span", null, result._tag)
}

describe("account-keyed replica atoms", () => {
  it("returns Initial during SSR without accessing browser globals", () => {
    const html = renderToStaticMarkup(
      createElement(RegistryProvider, {}, createElement(ReplicaStateProbe)),
    )

    expect(html).toBe("<span>Initial</span>")
  })

  it("encodes atom keys in stable schema field order", () => {
    expect(accountKey({ serverUrl, userId: "alice" })).toBe(
      `{"serverUrl":"${serverUrl}","userId":"alice"}`,
    )
    expect(replicaKey({ serverUrl, userId: "alice", characterId: "fox" })).toBe(
      `{"serverUrl":"${serverUrl}","userId":"alice","characterId":"fox"}`,
    )
  })

  it.live(
    "a disposed account registry closes its replica but keeps the journal",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeReplicaAtoms(() => platform)
        const key = {
          serverUrl,
          userId: "alice",
          characterId: "fox",
        }
        const atom = atoms.characterReplica(replicaKey(key))

        const registry = AtomRegistry.make()
        const unmount = registry.mount(atom)
        const replica = yield* waitReplica(registry, atom)
        const before = yield* entryCount(replica)
        yield* replica.patch({ name: "Durable after disposal" })
        const written = yield* entryCount(replica)
        expect(written).toBeGreaterThan(before)
        unmount()
        yield* disposeRegistry(registry)
        yield* waitDestroyed(replica.doc)

        // A fresh registry is a new activation. It must rebuild from the durable
        // journal rather than reuse the previous runtime's in-memory value.
        const reopened = AtomRegistry.make()
        const reopenedAtom = atoms.characterReplica(replicaKey(key))
        const reopenedReplica = yield* waitReplica(reopened, reopenedAtom)
        expect(yield* entryCount(reopenedReplica)).toBeGreaterThanOrEqual(
          written,
        )
        yield* disposeRegistry(reopened)
      }),
  )

  it.live("a fresh account registry never observes another account", () =>
    Effect.gen(function* () {
      const alicePlatform = localPlatform()
      const bobPlatform = localPlatform()
      const atoms = makeReplicaAtoms((account: AccountKey) =>
        account.userId === "alice" ? alicePlatform : bobPlatform,
      )
      const aliceRegistry = AtomRegistry.make()
      const bobRegistry = AtomRegistry.make()
      const aliceAtom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
      )
      const bobAtom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "bob", characterId: "fox" }),
      )

      const alice = yield* waitReplica(aliceRegistry, aliceAtom)
      yield* alice.patch({ name: "Alice only" })
      expect(yield* entryCount(alice)).toBeGreaterThan(0)

      const bob = yield* waitReplica(bobRegistry, bobAtom)
      expect(bob).not.toBe(alice)
      expect(bob.config.userId).toBe("bob")
      expect(yield* entryCount(bob)).toBe(0)

      // The old account's replica cannot become the new account's value or
      // receive the new account's edits.
      yield* alice.patch({ name: "Still Alice" })
      expect(yield* entryCount(alice)).toBeGreaterThan(1)
      expect(yield* entryCount(bob)).toBe(0)

      yield* disposeRegistry(aliceRegistry)
      yield* disposeRegistry(bobRegistry)
    }),
  )

  it.live(
    "an unobserved character releases its replica after the idle TTL",
    () =>
      Effect.gen(function* () {
        const platform = localPlatform()
        const atoms = makeReplicaAtoms(() => platform)
        const registry = AtomRegistry.make({
          defaultIdleTTL: 50,
          timeoutResolution: 10,
        })
        const atom = atoms.characterReplica(
          replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
        )
        const unmount = registry.mount(atom)
        const replica = yield* waitReplica(registry, atom)

        unmount()
        yield* waitDestroyed(replica.doc)
        yield* disposeRegistry(registry)
      }),
  )

  it.live("a failing remote does not unload the local replica", () =>
    Effect.gen(function* () {
      const platform = localPlatform({ failingIdentity: true })
      const atoms = makeReplicaAtoms(() => platform)
      const registry = AtomRegistry.make()
      const atom = atoms.characterReplica(
        replicaKey({ serverUrl, userId: "alice", characterId: "fox" }),
      )
      const replica = yield* waitReplica(registry, atom)

      yield* replica.patch({ name: "Local despite expiry" })
      expect(yield* entryCount(replica)).toBeGreaterThan(0)
      expect(replica.doc.isDestroyed).toBe(false)
      yield* disposeRegistry(registry)
    }),
  )
})
