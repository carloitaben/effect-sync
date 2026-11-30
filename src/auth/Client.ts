import { createAuthClient } from "better-auth/client"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as FetchHttpClient from "effect/http/FetchHttpClient"
import * as HttpClient from "effect/http/HttpClient"
import * as HttpClientRequest from "effect/http/HttpClientRequest"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import { AccessRole } from "./AccessRole.ts"

export const User = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  email: Schema.String,
})
export type User = typeof User.Type

type AuthSession = ReturnType<typeof createAuthClient>["$Infer"]["Session"]
export type SessionIdentity = {
  readonly sessionId: string
  readonly user: AuthSession["user"]
}

export const Access = Schema.Struct({
  characterId: Schema.String,
  role: AccessRole,
})
export type Access = typeof Access.Type
export const GrantRole = Schema.Literals(["editor", "viewer"])
export type GrantRole = typeof GrantRole.Type

const MeResponse = Schema.Struct({
  user: User,
  access: Schema.Array(Access),
})

const UsersResponse = Schema.Array(User)

export class HttpFailure extends Data.TaggedError("AuthHttpFailure")<{
  readonly operation: string
  readonly status: number
  readonly message: string
}> {}

export class DecodeFailure extends Data.TaggedError("AuthDecodeFailure")<{
  readonly operation: string
  readonly cause: unknown
}> {}

const decode = <A, I, R>(
  operation: string,
  schema: Schema.Codec<A, I, R>,
  body: unknown,
) =>
  Schema.decodeUnknownEffect(schema)(body).pipe(
    Effect.mapError((cause) => new DecodeFailure({ operation, cause })),
  )

const make = Effect.gen(function* () {
  const client = yield* HttpClient.HttpClient
  const sdk = (serverUrl: string) =>
    createAuthClient({
      baseURL: serverUrl,
      fetchOptions: { credentials: "include", throw: true },
    })
  const sdkRequest = <A>(
    operation: string,
    request: (signal: AbortSignal) => Promise<A>,
  ) =>
    Effect.tryPromise({
      try: request,
      catch: (cause) => {
        const status =
          typeof cause === "object" && cause !== null && "status" in cause
            ? Number(cause.status)
            : 0
        return new HttpFailure({
          operation,
          status,
          message:
            status > 0
              ? `${operation} failed with HTTP ${status}`
              : cause instanceof Error
                ? cause.message
                : `${operation} request failed`,
        })
      },
    })
  const execute = (
    operation: string,
    request: HttpClientRequest.HttpClientRequest,
  ) =>
    Effect.gen(function* () {
      const response = yield* client.execute(request).pipe(
        Effect.provideService(FetchHttpClient.RequestInit, {
          credentials: "include",
        }),
      )
      if (response.status < 200 || response.status >= 300) {
        return yield* new HttpFailure({
          operation,
          status: response.status,
          message: `${operation} failed with HTTP ${response.status}`,
        })
      }
      return yield* response.json
    }).pipe(Effect.withTracerEnabled(false))
  const url = (serverUrl: string, path: string) =>
    `${serverUrl.replace(/\/+$/, "")}${path}`

  const session = Effect.fn("AuthClient.session")(function* (
    serverUrl: string,
  ) {
    const result = yield* sdkRequest("session", (signal) =>
      sdk(serverUrl).getSession(undefined, { signal }),
    )
    return result === null
      ? null
      : { sessionId: result.session.id, user: result.user }
  })

  const signIn = Effect.fn("AuthClient.signIn")(function* (
    serverUrl: string,
    email: string,
    password: string,
  ) {
    yield* sdkRequest("sign-in", (signal) =>
      sdk(serverUrl).signIn.email({ email, password }, { signal }),
    )
    const currentSession = yield* session(serverUrl)
    if (currentSession === null) {
      return yield* new DecodeFailure({
        operation: "sign-in",
        cause: new Error("session missing after successful sign-in"),
      })
    }
    return currentSession
  })

  const signOut = Effect.fn("AuthClient.signOut")(function* (
    serverUrl: string,
  ) {
    yield* sdkRequest("sign-out", (signal) =>
      sdk(serverUrl).signOut(undefined, { signal }),
    )
  })

  const me = Effect.fn("AuthClient.me")(function* (serverUrl: string) {
    const body = yield* execute(
      "me",
      HttpClientRequest.get(url(serverUrl, "/me")),
    )
    return yield* decode("me", MeResponse, body)
  })

  const users = Effect.fn("AuthClient.users")(function* (serverUrl: string) {
    const body = yield* execute(
      "users",
      HttpClientRequest.get(url(serverUrl, "/users")),
    )
    return yield* decode("users", UsersResponse, body)
  })

  const setRole = Effect.fn("AuthClient.setRole")(function* (
    serverUrl: string,
    characterId: string,
    userId: string,
    role: GrantRole,
  ) {
    const request = yield* HttpClientRequest.schemaBodyJson(
      Schema.Struct({
        characterId: Schema.String,
        userId: Schema.String,
        role: GrantRole,
      }),
    )({ characterId, userId, role })(
      HttpClientRequest.post(url(serverUrl, "/dev/permissions")),
    ).pipe(
      Effect.mapError(
        (cause) => new DecodeFailure({ operation: "permissions", cause }),
      ),
    )
    const body = yield* execute("permissions", request)
    yield* decode("permissions", Access, body)
  })

  const removeAccess = Effect.fn("AuthClient.removeAccess")(function* (
    serverUrl: string,
    characterId: string,
    userId: string,
  ) {
    const bodySchema = Schema.Struct({
      characterId: Schema.String,
      userId: Schema.String,
    })
    const request = yield* HttpClientRequest.schemaBodyJson(bodySchema)({
      characterId,
      userId,
    })(HttpClientRequest.delete(url(serverUrl, "/dev/permissions"))).pipe(
      Effect.mapError(
        (cause) => new DecodeFailure({ operation: "permissions", cause }),
      ),
    )
    const body = yield* execute("remove access", request)
    yield* decode("remove access", bodySchema, body)
  })

  return {
    session,
    signIn,
    signOut,
    me,
    users,
    setRole,
    removeAccess,
  }
})

export class Client extends Context.Service<
  Client,
  Effect.Success<typeof make>
>()("effect-sync/Auth/Client") {}

export const layer = Layer.effect(Client, Effect.map(make, Client.of)).pipe(
  Layer.provide([
    FetchHttpClient.layer,
    Layer.succeed(FetchHttpClient.RequestInit, { credentials: "include" }),
  ]),
)

export const session = Effect.fn("AuthClient.session")(function* (
  serverUrl: string,
) {
  return yield* Effect.flatMap(Client, (client) =>
    client.session(serverUrl),
  ).pipe(Effect.provide(layer))
})
