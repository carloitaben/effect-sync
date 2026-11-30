import { eq } from "drizzle-orm"
import * as Clock from "effect/Clock"
import * as Context from "effect/Context"
import * as Duration from "effect/Duration"
import * as Effect from "effect/Effect"
import { EventLog, EventLogMessage } from "effect/eventlog"
import * as Headers from "effect/http/Headers"
import * as Layer from "effect/Layer"
import * as PubSub from "effect/PubSub"
import * as Rpc from "effect/rpc/Rpc"
import * as Schema from "effect/Schema"
import { SqlClient } from "effect/sql"
import * as SqlSchema from "effect/sql/SqlSchema"
import * as Auth from "../auth/Auth.ts"
import {
  SessionRpcAuthUnavailable,
  SessionRpcMiddleware,
} from "../auth/SessionRpc.ts"
import { characterIdFromStoreId } from "../character/Character.ts"
import { Database } from "./db/Database.ts"
import { identities } from "./db/schema.ts"

interface SessionPrincipal {
  readonly sessionId: string
  readonly userId: string
  readonly expiresAt: Date
}

class PinnedSession extends Context.Service<PinnedSession, SessionPrincipal>()(
  "effect-sync/SessionRpc/PinnedSession",
) {}

interface CharacterAccessRevocation {
  readonly characterId: string
  readonly userId: string
}

export class Control extends Context.Service<
  Control,
  {
    readonly revokeCharacterAccess: (
      input: CharacterAccessRevocation,
    ) => Effect.Effect<void>
  }
>()("effect-sync/SessionRpc/Control") {}

const sessionError = (requestTag: string, publicKey?: string) =>
  new EventLogMessage.EventLogProtocolError({
    requestTag,
    publicKey,
    code: "Unauthorized",
    message: "Session is no longer valid; recheck authentication",
  })

const asWebHeaders = (headers: Headers.Headers) =>
  new globalThis.Headers(Object.entries(headers))

const payloadPublicKey = (payload: unknown) => {
  if (
    typeof payload !== "object" ||
    payload === null ||
    !("publicKey" in payload)
  ) {
    return undefined
  }
  const value = payload.publicKey
  return typeof value === "string" ? value : undefined
}

const layer = Layer.effectContext(
  Effect.gen(function* () {
    const auth = yield* Auth.Auth
    const db = yield* Database
    const identityUserForKey = SqlSchema.findOneOption({
      Request: Schema.Struct({ publicKey: Schema.String }),
      Result: Schema.Struct({ userId: Schema.String }),
      execute: ({ publicKey }) =>
        db
          .select({ userId: identities.userId })
          .from(identities)
          .where(eq(identities.publicKey, publicKey))
          .limit(1),
    })
    const sqlContext = yield* Effect.context<SqlClient.SqlClient>()
    const accessRevocations =
      yield* PubSub.unbounded<CharacterAccessRevocation>()

    const authUnavailable = (requestTag: string) =>
      new SessionRpcAuthUnavailable({
        requestTag,
        message: "Authentication lookup unavailable",
      })

    const getSession = (headers: globalThis.Headers, requestTag: string) =>
      Effect.provideContext(auth.getSession(headers), sqlContext).pipe(
        Effect.tapError((cause) =>
          Effect.logError("RPC session lookup failed", cause),
        ),
        Effect.mapError(() => authUnavailable(requestTag)),
      )

    const validatePrincipal = Effect.fn("SessionRpc.validatePrincipal")(
      function* (
        headers: globalThis.Headers,
        client: Rpc.ServerClient,
        requestTag: string,
      ) {
        const session = yield* getSession(headers, requestTag)
        if (session === undefined) return yield* sessionError(requestTag)

        const pinned = Context.getOrUndefined(client.annotations, PinnedSession)
        if (
          pinned !== undefined &&
          (pinned.sessionId !== session.id || pinned.userId !== session.user.id)
        ) {
          return yield* sessionError(requestTag)
        }
        const principal: SessionPrincipal = pinned ?? {
          sessionId: session.id,
          userId: session.user.id,
          expiresAt: session.expiresAt,
        }
        if (pinned === undefined) client.annotate(PinnedSession, principal)

        return principal
      },
    )

    const verifyIdentity = Effect.fn("SessionRpc.verifyIdentity")(function* (
      publicKey: string,
      userId: string,
      requestTag: string,
    ) {
      const identity = yield* identityUserForKey({ publicKey }).pipe(
        Effect.provideContext(sqlContext),
        Effect.tapError((cause) =>
          Effect.logError("RPC identity lookup failed", cause),
        ),
        Effect.mapError(() => authUnavailable(requestTag)),
      )
      if (identity._tag === "None" || identity.value.userId !== userId) {
        return yield* sessionError(requestTag, publicKey)
      }
    })

    const waitForSessionRevocation = (
      subscription: PubSub.Subscription<Auth.SessionRevocation>,
      principal: SessionPrincipal,
      requestTag: string,
    ) =>
      Effect.gen(function* () {
        while (true) {
          const revocation = yield* PubSub.take(subscription)
          if (revocation.sessionId === principal.sessionId) {
            return yield* sessionError(requestTag)
          }
        }
      })

    const waitForAccessRevocation = (
      subscription: PubSub.Subscription<CharacterAccessRevocation>,
      principal: SessionPrincipal,
      characterId: string,
      requestTag: string,
    ) =>
      Effect.gen(function* () {
        while (true) {
          const revocation = yield* PubSub.take(subscription)
          if (
            revocation.userId === principal.userId &&
            revocation.characterId === characterId
          ) {
            return yield* sessionError(requestTag)
          }
        }
      })

    const waitForExpiry = (
      headers: globalThis.Headers,
      principal: SessionPrincipal,
      requestTag: string,
    ) =>
      Effect.gen(function* () {
        let expiresAt = principal.expiresAt.getTime()
        while (true) {
          const now = yield* Clock.currentTimeMillis
          yield* Effect.sleep(Duration.millis(Math.max(1, expiresAt - now)))
          const session = yield* getSession(headers, requestTag)
          if (
            session === undefined ||
            session.id !== principal.sessionId ||
            session.user.id !== principal.userId
          ) {
            return yield* sessionError(requestTag)
          }
          // GET /api/auth/get-session can refresh the durable expiry for this
          // same session. Re-read it at the old deadline before ending a socket.
          expiresAt = session.expiresAt.getTime()
        }
      })

    const middleware = SessionRpcMiddleware.of((effect, options) =>
      Effect.scoped(
        Effect.gen(function* () {
          const headers = asWebHeaders(options.headers)
          const requestTag = options.rpc._tag
          if (Headers.has(options.headers, "authorization")) {
            return yield* sessionError(requestTag)
          }

          const principal = yield* validatePrincipal(
            headers,
            options.client,
            requestTag,
          )
          const eventIdentity = Context.getOrUndefined(
            options.client.annotations,
            EventLog.Identity,
          )
          const publicKeys = new Set<string>()
          const requestPublicKey = payloadPublicKey(options.payload)
          if (requestPublicKey !== undefined) publicKeys.add(requestPublicKey)
          if (eventIdentity !== undefined) {
            publicKeys.add(eventIdentity.publicKey)
          }
          for (const publicKey of publicKeys) {
            yield* verifyIdentity(publicKey, principal.userId, requestTag)
          }

          const sessionSubscription = yield* auth.sessionRevocationSubscription
          const characterId = (() => {
            const payload = options.payload
            if (
              typeof payload !== "object" ||
              payload === null ||
              !("storeId" in payload)
            ) {
              return undefined
            }
            const storeId = payload.storeId
            return typeof storeId === "string"
              ? characterIdFromStoreId(storeId)
              : undefined
          })()
          const accessSubscription =
            characterId === undefined
              ? undefined
              : yield* PubSub.subscribe(accessRevocations)

          // Subscribe first, then re-read durable state. This closes the race
          // where logout lands between the initial DB check and subscription.
          const confirmed = yield* validatePrincipal(
            headers,
            options.client,
            requestTag,
          )
          if (confirmed.sessionId !== principal.sessionId) {
            return yield* sessionError(requestTag)
          }

          const revoked = Effect.raceFirst(
            waitForSessionRevocation(
              sessionSubscription,
              principal,
              requestTag,
            ),
            waitForExpiry(headers, principal, requestTag),
          )
          const disconnected =
            accessSubscription === undefined || characterId === undefined
              ? revoked
              : Effect.raceFirst(
                  revoked,
                  waitForAccessRevocation(
                    accessSubscription,
                    principal,
                    characterId,
                    requestTag,
                  ),
                )

          return yield* Effect.raceFirst(effect, disconnected)
        }),
      ),
    )

    return Context.empty().pipe(
      Context.add(
        Control,
        Control.of({
          revokeCharacterAccess: (input) =>
            PubSub.publish(accessRevocations, input).pipe(Effect.asVoid),
        }),
      ),
      Context.add(SessionRpcMiddleware, middleware),
    )
  }),
)

export { layer }
