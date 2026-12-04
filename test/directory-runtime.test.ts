import { describe, expect, it, vi } from "@effect/vitest"
import * as Effect from "effect/Effect"
import { EventJournal } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import { TestClock } from "effect/testing"
import * as DirectoryRuntime from "../src/directory/Runtime.ts"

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
  return Layer.succeed(KeyValueStore.KeyValueStore, service)
}

class TestBroadcastChannel extends EventTarget {
  constructor(_name: string) {
    super()
  }
  postMessage(_message: unknown) {}
  close() {}
}

describe("directory runtime lifecycle", () => {
  it("refreshes on mount and every 30 seconds only while visible and online, then disposes", async () => {
    let visibility: DocumentVisibilityState = "visible"
    let online = true
    const documentTarget = new EventTarget()
    Object.defineProperty(documentTarget, "visibilityState", {
      get: () => visibility,
    })
    const navigatorTarget = {
      get onLine() {
        return online
      },
    }

    const fetchStub = vi.fn(async (input: RequestInfo | URL) => {
      const url =
        input instanceof Request
          ? input.url
          : input instanceof URL
            ? input.href
            : input
      if (!url.endsWith("/directory"))
        throw new Error(`Unexpected request: ${url}`)
      return new Response(
        JSON.stringify({ _tag: "Snapshot", userId: "test-user", rows: [] }),
        { status: 200, headers: { "content-type": "application/json" } },
      )
    })
    vi.stubGlobal("document", documentTarget)
    vi.stubGlobal("navigator", navigatorTarget)
    vi.stubGlobal("window", new EventTarget())
    vi.stubGlobal("BroadcastChannel", TestBroadcastChannel)
    vi.stubGlobal("fetch", fetchStub)

    const platform = {
      persistent: memory(),
      journal: () => EventJournal.layerMemory,
    }
    const account = { serverUrl: "https://directory.test", userId: "test-user" }

    try {
      await Effect.runPromise(
        Effect.gen(function* () {
          yield* Effect.scoped(
            Effect.gen(function* () {
              const runtime = yield* DirectoryRuntime.makeDirectoryRuntime(
                account,
                platform,
              )
              yield* TestClock.adjust("0 seconds")
              expect(fetchStub).toHaveBeenCalledTimes(1)

              yield* TestClock.adjust("29 seconds")
              expect(fetchStub).toHaveBeenCalledTimes(1)
              yield* TestClock.adjust("1 second")
              expect(fetchStub).toHaveBeenCalledTimes(2)

              visibility = "hidden"
              document.dispatchEvent(new Event("visibilitychange"))
              yield* TestClock.adjust("0 seconds")
              yield* TestClock.adjust("30 seconds")
              expect(fetchStub).toHaveBeenCalledTimes(2)

              visibility = "visible"
              yield* runtime.refresh()
              expect(fetchStub).toHaveBeenCalledTimes(3)

              online = false
              window.dispatchEvent(new Event("offline"))
              yield* runtime.refresh()
              expect(fetchStub).toHaveBeenCalledTimes(3)
              yield* TestClock.adjust("30 seconds")
              expect(fetchStub).toHaveBeenCalledTimes(3)

              online = true
              yield* runtime.refresh()
              expect(fetchStub).toHaveBeenCalledTimes(4)
            }),
          )
          yield* TestClock.adjust("60 seconds")
          expect(fetchStub).toHaveBeenCalledTimes(4)
        }).pipe(Effect.provide(TestClock.layer())),
      )
    } finally {
      vi.unstubAllGlobals()
    }
  })
})
