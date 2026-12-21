import { describe, expect, it } from "@effect/vitest"
import * as Context from "effect/Context"
import * as Effect from "effect/Effect"
import { EventJournal, EventLogMessage, EventLogRemote } from "effect/eventlog"
import * as Layer from "effect/Layer"
import * as KeyValueStore from "effect/persistence/KeyValueStore"
import * as Stream from "effect/Stream"
import { SessionRpcAuthUnavailable } from "../src/auth/SessionRpc.ts"
import * as CharacterReplica from "../src/character/CharacterReplica.ts"
import * as BrowserReplica from "../src/replication/BrowserReplica.ts"
import type { ReplicaPlatform } from "../src/replication/ReplicaPlatform.ts"
import { replicaAddressForDatabase } from "../src/replication/ReplicaPlatform.ts"

const unusedLayer = Effect.die("unused character auth platform layer")

const platform: ReplicaPlatform = {
  resolveAddress: replicaAddressForDatabase,
  journal: () => Layer.effect(EventJournal.EventJournal, unusedLayer),
  remote: () => Layer.effect(EventLogRemote.EventLogRemote, unusedLayer),
  registerIdentity: () => Effect.void,
  withIdentityLock: (_account, effect) => effect,
  persistent: Layer.effect(KeyValueStore.KeyValueStore, unusedLayer),
  session: Layer.effect(KeyValueStore.KeyValueStore, unusedLayer),
  recoveryHints: Stream.empty,
}

const characterAuthPolicy = Effect.scoped(
  Effect.gen(function* () {
    const context = yield* Layer.build(
      CharacterReplica.owner(
        Layer.succeed(BrowserReplica.Owner, { userId: "alice", platform }),
        "fox",
      ),
    )
    const policy = Context.get(context, BrowserReplica.BoundOwner).config
      .syncPolicy
    if (policy._tag !== "Controlled") {
      return yield* Effect.die("expected controlled character sync policy")
    }
    return policy
  }),
)

type CharacterAuthPolicy = Effect.Success<typeof characterAuthPolicy>

const classifiers = (policy: CharacterAuthPolicy) => {
  const { isAuthenticationFailure, isAuthenticationUnavailable } = policy
  if (
    isAuthenticationFailure === undefined ||
    isAuthenticationUnavailable === undefined
  ) {
    throw new Error("expected authentication classifiers")
  }
  return { isAuthenticationFailure, isAuthenticationUnavailable }
}

const classify = (policy: CharacterAuthPolicy, error: unknown) => {
  const { isAuthenticationFailure, isAuthenticationUnavailable } =
    classifiers(policy)
  return {
    failure: isAuthenticationFailure(error),
    unavailable: isAuthenticationUnavailable(error),
  }
}

const protocolError = (code: "Unauthorized" | "Forbidden") =>
  new EventLogMessage.EventLogProtocolError({
    requestTag: "EventLog.Changes",
    code,
    message: code,
  })

const authUnavailable = () =>
  new SessionRpcAuthUnavailable({
    requestTag: "EventLog.Changes",
    message: "Authentication lookup unavailable",
  })

describe("character authentication sync policy", () => {
  it.effect(
    "distinguishes unauthorized, forbidden, and unavailable errors",
    () =>
      Effect.gen(function* () {
        const policy = yield* characterAuthPolicy
        expect(classify(policy, protocolError("Unauthorized"))).toEqual({
          failure: true,
          unavailable: false,
        })
        expect(classify(policy, protocolError("Forbidden"))).toEqual({
          failure: false,
          unavailable: false,
        })
        expect(classify(policy, authUnavailable())).toEqual({
          failure: false,
          unavailable: true,
        })
      }),
  )

  it.effect(
    "keeps native protocol error classification ahead of nested causes and reasons",
    () =>
      Effect.gen(function* () {
        const policy = yield* characterAuthPolicy
        const unauthorized = protocolError("Unauthorized")
        const forbidden = Object.assign(protocolError("Forbidden"), {
          cause: unauthorized,
          reason: unauthorized,
        })
        expect(classify(policy, forbidden)).toEqual({
          failure: false,
          unavailable: false,
        })
      }),
  )

  it.effect(
    "walks cause then reason for wrappers, arrays, and inherited properties",
    () =>
      Effect.gen(function* () {
        const policy = yield* characterAuthPolicy
        const unauthorized = protocolError("Unauthorized")
        const forbidden = protocolError("Forbidden")
        const missing = authUnavailable()
        expect(
          classify(policy, new Error("wrapped", { cause: unauthorized })),
        ).toEqual({ failure: true, unavailable: false })
        expect(classify(policy, { reason: unauthorized })).toEqual({
          failure: true,
          unavailable: false,
        })
        expect(classify(policy, { cause: { reason: missing } })).toEqual({
          failure: false,
          unavailable: true,
        })
        expect(
          classify(policy, { cause: forbidden, reason: unauthorized }),
        ).toEqual({
          failure: true,
          unavailable: false,
        })
        expect(classify(policy, { reason: { cause: missing } })).toEqual({
          failure: false,
          unavailable: true,
        })
        expect(
          classify(policy, Object.assign([], { cause: unauthorized })),
        ).toEqual({ failure: true, unavailable: false })
        expect(
          classify(policy, Object.create({ reason: unauthorized })),
        ).toEqual({ failure: true, unavailable: false })
      }),
  )

  it.effect("short-circuits a matching cause before reading the reason", () =>
    Effect.gen(function* () {
      const policy = yield* characterAuthPolicy
      const { isAuthenticationFailure, isAuthenticationUnavailable } =
        classifiers(policy)
      const unauthorized = protocolError("Unauthorized")
      const forbidden = protocolError("Forbidden")
      const missing = authUnavailable()
      let failureReasonReads = 0
      expect(
        isAuthenticationFailure({
          cause: unauthorized,
          get reason() {
            failureReasonReads++
            return protocolError("Unauthorized")
          },
        }),
      ).toBe(true)
      expect(failureReasonReads).toBe(0)

      let unavailableReasonReads = 0
      expect(
        isAuthenticationUnavailable({
          cause: missing,
          get reason() {
            unavailableReasonReads++
            return missing
          },
        }),
      ).toBe(true)
      expect(unavailableReasonReads).toBe(0)

      let fallbackReads = 0
      expect(
        isAuthenticationFailure({
          cause: forbidden,
          get reason() {
            fallbackReads++
            return unauthorized
          },
        }),
      ).toBe(true)
      expect(fallbackReads).toBe(1)
    }),
  )

  it.effect(
    "rejects null, primitives, arrays without causes, and functions as error wrappers",
    () =>
      Effect.gen(function* () {
        const policy = yield* characterAuthPolicy
        const { isAuthenticationFailure, isAuthenticationUnavailable } =
          classifiers(policy)
        const functionError = Object.assign(() => "not an error", {
          cause: protocolError("Unauthorized"),
          reason: authUnavailable(),
          _tag: "SessionRpcAuthUnavailable",
        })
        const values: ReadonlyArray<unknown> = [
          null,
          undefined,
          0,
          "Unauthorized",
          true,
          Symbol("auth"),
          [],
          functionError,
        ]
        for (const value of values) {
          expect(isAuthenticationFailure(value)).toBe(false)
          expect(isAuthenticationUnavailable(value)).toBe(false)
        }
      }),
  )
})
