import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as FetchHttpClient from "effect/http/FetchHttpClient"
import * as HttpClient from "effect/http/HttpClient"
import * as HttpClientError from "effect/http/HttpClientError"
import * as HttpClientRequest from "effect/http/HttpClientRequest"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"

export const User = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  email: Schema.String,
})
export type User = typeof User.Type

const SessionIdentityResponse = Schema.Struct({
  session: Schema.Struct({ id: Schema.String }),
  user: User,
})
const SessionResponse = Schema.NullOr(SessionIdentityResponse)
const SignInResponse = Schema.Struct({ user: User })
export type SessionIdentity = {
  readonly sessionId: string
  readonly user: User
}

export const Access = Schema.Struct({
  characterId: Schema.String,
  role: Schema.Literals(["owner", "editor", "viewer"]),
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

export interface Service {
  readonly session: (
    serverUrl: string,
  ) => Effect.Effect<
    SessionIdentity | null,
    HttpClientError.HttpClientError | HttpFailure | DecodeFailure
  >
  readonly signIn: (
    serverUrl: string,
    email: string,
    password: string,
  ) => Effect.Effect<
    SessionIdentity,
    HttpClientError.HttpClientError | HttpFailure | DecodeFailure
  >
  readonly signOut: (
    serverUrl: string,
  ) => Effect.Effect<
    void,
    HttpClientError.HttpClientError | HttpFailure | DecodeFailure
  >
  readonly me: (
    serverUrl: string,
  ) => Effect.Effect<
    typeof MeResponse.Type,
    HttpClientError.HttpClientError | HttpFailure | DecodeFailure
  >
  readonly users: (
    serverUrl: string,
  ) => Effect.Effect<
    typeof UsersResponse.Type,
    HttpClientError.HttpClientError | HttpFailure | DecodeFailure
  >
  readonly setRole: (
    serverUrl: string,
    characterId: string,
    userId: string,
    role: GrantRole,
  ) => Effect.Effect<
    void,
    HttpClientError.HttpClientError | HttpFailure | DecodeFailure
  >
  readonly removeAccess: (
    serverUrl: string,
    characterId: string,
    userId: string,
  ) => Effect.Effect<
    void,
    HttpClientError.HttpClientError | HttpFailure | DecodeFailure
  >
}

export class Client extends Context.Service<Client, Service>()(
  "effect-sync/Auth/Client",
) {}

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
    const body = yield* execute(
      "session",
      HttpClientRequest.get(url(serverUrl, "/api/auth/get-session")),
    )
    const result = yield* decode("session", SessionResponse, body)
    return result === null
      ? null
      : { sessionId: result.session.id, user: result.user }
  })

  const signIn = Effect.fn("AuthClient.signIn")(function* (
    serverUrl: string,
    email: string,
    password: string,
  ) {
    const request = yield* HttpClientRequest.schemaBodyJson(
      Schema.Struct({ email: Schema.String, password: Schema.String }),
    )({ email, password })(
      HttpClientRequest.post(url(serverUrl, "/api/auth/sign-in/email")),
    ).pipe(
      Effect.mapError(
        (cause) => new DecodeFailure({ operation: "sign-in", cause }),
      ),
    )
    const body = yield* execute("sign-in", request)
    yield* decode("sign-in", SignInResponse, body)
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
    const body = yield* execute(
      "sign-out",
      HttpClientRequest.post(url(serverUrl, "/api/auth/sign-out")),
    )
    yield* decode(
      "sign-out",
      Schema.Struct({ success: Schema.Literal(true) }),
      body,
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

  return Client.of({
    session,
    signIn,
    signOut,
    me,
    users,
    setRole,
    removeAccess,
  })
})

export const layer = Layer.effect(Client, make).pipe(
  Layer.provide([
    FetchHttpClient.layer,
    Layer.succeed(FetchHttpClient.RequestInit, { credentials: "include" }),
  ]),
)

export const session = (serverUrl: string) =>
  Effect.flatMap(Client, (client) => client.session(serverUrl)).pipe(
    Effect.provide(layer),
  )
