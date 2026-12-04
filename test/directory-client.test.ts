import { describe, expect, it } from "@effect/vitest"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as SubscriptionRef from "effect/SubscriptionRef"
import { makeClientDirectory } from "../src/directory/Client.ts"

const memory = () => {
  const values = new Map<string, string>()
  const service = KeyValueStore.makeStringOnly({
    get: (key) => Effect.sync(() => values.get(key)),
    set: (key, value) => Effect.sync(() => void values.set(key, value)),
    remove: (key) => Effect.sync(() => void values.delete(key)),
    clear: Effect.sync(() => values.clear()),
    size: Effect.sync(() => values.size),
    keys: Effect.sync(() => [...values.keys()]),
  })
  return { values, layer: Layer.succeed(KeyValueStore.KeyValueStore, service) }
}

const fox = {
  id: "fox",
  name: "Fox",
  species: "red fox",
  status: "draft" as const,
  isArchived: false,
  role: "owner" as const,
}
const foxCharacter = {
  id: "fox",
  name: "Fox",
  species: "red fox",
  status: "draft" as const,
  isArchived: false,
}
const snapshot = (...rows: ReadonlyArray<typeof fox>) => ({
  _tag: "Snapshot" as const,
  userId: "alice",
  rows,
})
const make = (
  storage: ReturnType<typeof memory>,
  fetchSnapshot: () => Effect.Effect<unknown, unknown>,
  userId = "alice",
) =>
  Effect.runPromise(
    makeClientDirectory({
      serverUrl: "https://example.test/app/",
      userId,
      fetchSnapshot,
    }).pipe(Effect.provide(storage.layer)),
  )
const getState = (client: Awaited<ReturnType<typeof make>>) =>
  Effect.runPromise(SubscriptionRef.get(client.state))

describe("client directory model", () => {
  it("scopes persisted snapshots by server and account, then queries cached rows", async () => {
    const storage = memory()
    const first = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(first.refreshSnapshot())
    const other = await make(storage, () => Effect.succeed(snapshot()), "bob")
    expect(
      (await Effect.runPromise(first.query({ search: "FOX" }))).map(
        (r) => r.id,
      ),
    ).toEqual(["fox"])
    expect((await getState(other)).rows).toEqual([])
    const reloaded = await make(storage, () => Effect.die("network"))
    expect((await getState(reloaded)).rows).toEqual([fox])
    expect(await Effect.runPromise(reloaded.membership("fox"))).toEqual({
      _tag: "Member",
      role: "owner",
    })
  })

  it("distinguishes an uninitialized cache from an authoritative empty snapshot", async () => {
    const storage = memory()
    const initial = await make(storage, () => Effect.succeed(snapshot()))
    expect((await getState(initial)).snapshotKnown).toBe(false)
    await Effect.runPromise(initial.refreshSnapshot())
    expect((await getState(initial)).snapshotKnown).toBe(true)
    const reloaded = await make(storage, () => Effect.die("unused"))
    expect((await getState(reloaded)).snapshotKnown).toBe(true)
    expect((await getState(reloaded)).rows).toEqual([])
  })

  it("derives membership only from an accepted full snapshot", async () => {
    const storage = memory()
    const initial = await make(storage, () => Effect.succeed(snapshot()))
    expect(await Effect.runPromise(initial.membership("fox"))).toEqual({
      _tag: "Unknown",
    })
    await Effect.runPromise(initial.refreshSnapshot())
    expect(await Effect.runPromise(initial.membership("fox"))).toEqual({
      _tag: "Revoked",
    })

    let fetch: Effect.Effect<unknown, unknown> = Effect.succeed(snapshot(fox))
    const client = await make(storage, () => fetch)
    await Effect.runPromise(client.refreshSnapshot())
    expect(await Effect.runPromise(client.membership("fox"))).toEqual({
      _tag: "Member",
      role: "owner",
    })
    await Effect.runPromise(
      client.applyLocalProjection("fox", Option.none(), true),
    )
    expect((await getState(client)).rows).toEqual([])
    expect(await Effect.runPromise(client.membership("fox"))).toEqual({
      _tag: "Member",
      role: "owner",
    })

    fetch = Effect.succeed({ ...snapshot(), _tag: "Query" })
    expect(
      await Effect.runPromise(client.refreshSnapshot().pipe(Effect.flip)),
    ).toMatchObject({ _tag: "Unavailable" })
    fetch = Effect.succeed({ ...snapshot(), userId: "bob" })
    expect(
      await Effect.runPromise(client.refreshSnapshot().pipe(Effect.flip)),
    ).toMatchObject({ _tag: "AccountMismatch" })
    fetch = Effect.fail("offline")
    expect(
      await Effect.runPromise(client.refreshSnapshot().pipe(Effect.flip)),
    ).toMatchObject({ _tag: "Unavailable" })
    expect(await Effect.runPromise(client.membership("fox"))).toEqual({
      _tag: "Member",
      role: "owner",
    })
  })

  it("persists pending edits and tombstones, retaining snapshot role", async () => {
    const storage = memory()
    const client = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(client.refreshSnapshot())
    await Effect.runPromise(
      client.applyLocalProjection(
        "fox",
        Option.some({ ...foxCharacter, name: "Vixen" }),
        true,
      ),
    )
    expect((await getState(client)).rows[0]).toMatchObject({
      name: "Vixen",
      role: "owner",
    })
    const reloaded = await make(storage, () => Effect.die("unused"))
    expect((await getState(reloaded)).pendingIds).toEqual(["fox"])
    await Effect.runPromise(
      reloaded.applyLocalProjection("fox", Option.none(), true),
    )
    expect((await getState(reloaded)).rows).toEqual([])
  })

  it("rejects unknown identities without granting directory membership", async () => {
    const storage = memory()
    const client = await make(storage, () => Effect.succeed(snapshot()))
    await Effect.runPromise(client.refreshSnapshot())
    const result = await Effect.runPromise(
      client
        .applyLocalProjection("intruder", Option.some(fox), true)
        .pipe(Effect.flip),
    )
    expect(result._tag).toBe("UnknownCharacter")
    expect(await Effect.runPromise(client.knownIds)).toEqual([])
  })

  it("rejects query and wrong-account responses without cache mutation", async () => {
    const storage = memory()
    const client = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(client.refreshSnapshot())
    const before = [...storage.values]
    const queryResponse = { ...snapshot(), _tag: "Query" as const }
    const queryClient = await make(storage, () => Effect.succeed(queryResponse))
    expect(
      await Effect.runPromise(queryClient.refreshSnapshot().pipe(Effect.flip)),
    ).toMatchObject({ _tag: "Unavailable" })
    const wrongClient = await make(storage, () =>
      Effect.succeed({ ...snapshot(fox), userId: "bob" }),
    )
    const wrongStateBefore = await getState(wrongClient)
    expect(
      await Effect.runPromise(wrongClient.refreshSnapshot().pipe(Effect.flip)),
    ).toMatchObject({ _tag: "AccountMismatch" })
    expect(await getState(wrongClient)).toEqual(wrongStateBefore)
    expect([...storage.values]).toEqual(before)
  })

  it("surfaces invalid cached data and retains it until an authorized rebuild", async () => {
    const storage = memory()
    const client = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(client.refreshSnapshot())
    const [key, bytes] = [...storage.values][0]!
    storage.values.set(key, "{not-json")
    const invalid = await make(storage, () => Effect.succeed(snapshot(fox)))
    expect((await getState(invalid)).error).toMatchObject({
      _tag: "CacheInvalid",
    })
    expect(storage.values.get(key)).toBe("{not-json")
    await Effect.runPromise(invalid.refreshSnapshot())
    expect((await getState(invalid)).error).toBeUndefined()
    expect(storage.values.get(key)).not.toBe("{not-json")
    expect(bytes).not.toBe("{not-json")
  })

  it("preserves concurrent local edits when rejecting a mismatched actor response", async () => {
    const storage = memory()
    const initial = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(initial.refreshSnapshot())
    let resolveWrong!: (value: unknown) => void
    const client = await make(storage, () =>
      Effect.callback<unknown, never>((resume) => {
        resolveWrong = (value) => resume(Effect.succeed(value))
      }),
    )
    const refresh = Effect.runPromise(
      client.refreshSnapshot().pipe(Effect.flip),
    )
    await Promise.resolve()
    await Effect.runPromise(
      client.applyLocalProjection(
        "fox",
        Option.some({ ...foxCharacter, name: "Local update" }),
        true,
      ),
    )
    resolveWrong({ ...snapshot(fox), userId: "bob" })
    expect(await refresh).toMatchObject({ _tag: "AccountMismatch" })
    expect((await getState(client)).rows[0]?.name).toBe("Local update")
    expect((await getState(client)).pendingIds).toEqual(["fox"])
    expect((await getState(client)).loading).toBe(false)
  })

  it("preserves cached rows on transport failure", async () => {
    const storage = memory()
    const client = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(client.refreshSnapshot())
    const offline = await make(storage, () => Effect.fail("offline"))
    expect(
      await Effect.runPromise(offline.refreshSnapshot().pipe(Effect.flip)),
    ).toMatchObject({ _tag: "Unavailable" })
    expect((await getState(offline)).rows).toEqual([fox])
  })

  it("keeps edits made during an older request and clears ack only on a later snapshot", async () => {
    const storage = memory()
    let resolveOld!: (value: unknown) => void
    const oldFetch = () =>
      Effect.callback<unknown, never>((resume) => {
        resolveOld = (value) => resume(Effect.succeed(value))
      })
    const client = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(client.refreshSnapshot())
    const oldRefresh = Effect.runPromise(
      makeClientDirectory({
        serverUrl: "https://example.test/app/",
        userId: "alice",
        fetchSnapshot: oldFetch,
      }).pipe(Effect.provide(storage.layer)),
    )
    const delayed = await oldRefresh
    const request = Effect.runPromise(delayed.refreshSnapshot())
    await Effect.runPromise(
      delayed.applyLocalProjection(
        "fox",
        Option.some({ ...foxCharacter, name: "Vixen" }),
        true,
      ),
    )
    await Promise.resolve()
    resolveOld(snapshot(fox))
    await request
    expect((await getState(delayed)).rows[0]?.name).toBe("Vixen")

    let resolveBeforeAck!: (value: unknown) => void
    const beforeAck = make(storage, () =>
      Effect.callback<unknown, never>((resume) => {
        resolveBeforeAck = (value) => resume(Effect.succeed(value))
      }),
    )
    const pendingClient = await beforeAck
    await Effect.runPromise(
      pendingClient.applyLocalProjection(
        "fox",
        Option.some({ ...foxCharacter, name: "Vixen" }),
        true,
      ),
    )
    const inFlight = Effect.runPromise(pendingClient.refreshSnapshot())
    await Effect.runPromise(
      pendingClient.applyLocalProjection(
        "fox",
        Option.some({ ...foxCharacter, name: "Vixen" }),
        false,
      ),
    )
    resolveBeforeAck(snapshot({ ...fox, name: "Server canonical" }))
    await inFlight
    expect((await getState(pendingClient)).rows[0]?.name).toBe("Vixen")
    const afterAck = Effect.runPromise(pendingClient.refreshSnapshot())
    await Promise.resolve()
    resolveBeforeAck(snapshot({ ...fox, name: "Server canonical" }))
    await afterAck
    expect((await getState(pendingClient)).rows[0]?.name).toBe(
      "Server canonical",
    )
  })

  it("ignores older snapshots that resolve after a newer full snapshot", async () => {
    const storage = memory()
    const client = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(client.refreshSnapshot())
    const pending: Array<(value: unknown) => void> = []
    const reload = await make(storage, () =>
      Effect.callback<unknown, never>((resume) => {
        pending.push((value) => resume(Effect.succeed(value)))
      }),
    )
    const first = Effect.runPromise(reload.refreshSnapshot())
    const second = Effect.runPromise(reload.refreshSnapshot())
    await Promise.resolve()
    await Promise.resolve()
    pending[1]?.(snapshot({ ...fox, name: "Newer" }))
    await second
    pending[0]?.(snapshot({ ...fox, name: "Older" }))
    await first
    expect((await getState(reload)).rows[0]?.name).toBe("Newer")
  })

  it("full snapshots remove unauthorized rows and overlays", async () => {
    const storage = memory()
    const client = await make(storage, () => Effect.succeed(snapshot(fox)))
    await Effect.runPromise(client.refreshSnapshot())
    await Effect.runPromise(
      client.applyLocalProjection("fox", Option.some(foxCharacter), true),
    )
    const removed = await make(storage, () => Effect.succeed(snapshot()))
    await Effect.runPromise(removed.refreshSnapshot())
    expect((await getState(removed)).rows).toEqual([])
    expect(await Effect.runPromise(removed.knownIds)).toEqual([])
  })
})
