import { betterAuth } from "better-auth"
import { AuthCallError, EffectSqlAdapter } from "better-auth-effect"
import * as RuntimeConfig from "effect/Config"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as PubSub from "effect/PubSub"
import * as Redacted from "effect/Redacted"
import * as Scope from "effect/Scope"
import { SqlClient } from "effect/sql"
import * as Stream from "effect/Stream"
import { demoAccounts } from "./demoAccounts.ts"

export const AUTH_PATH = "/api/auth"

export interface AuthConfig {
  readonly secret: string
  readonly baseURL: string
  readonly trustedOrigins: ReadonlyArray<string>
}

export interface Session {
  readonly id: string
  readonly expiresAt: Date
  readonly user: {
    readonly id: string
    readonly name: string
    readonly email: string
  }
}

export interface SessionRevocation {
  readonly sessionId: string
  readonly userId: string
}

class InvalidAuthConfig extends Data.TaggedError("InvalidAuthConfig")<{
  readonly message: string
}> {}

/**
 * Preserve the caller's SqlClient context for adapter transactions.
 */
export interface Service {
  readonly handler: (
    request: Request,
  ) => Effect.Effect<Response, AuthCallError, SqlClient.SqlClient>
  readonly getSession: (
    headers: Headers,
  ) => Effect.Effect<Session | undefined, AuthCallError, SqlClient.SqlClient>
  readonly isTrustedOrigin: (origin: string | undefined) => boolean
  readonly sessionRevocations: Stream.Stream<SessionRevocation>
  readonly sessionRevocationSubscription: Effect.Effect<
    PubSub.Subscription<SessionRevocation>,
    never,
    Scope.Scope
  >
  readonly createDemoAccount: (input: {
    readonly email: string
    readonly name: string
    readonly password: string
  }) => Effect.Effect<void, AuthCallError, SqlClient.SqlClient>
}

/** @effect-expect-leaking SqlClient */
export class Auth extends Context.Service<Auth, Service>()(
  "effect-sync/Auth",
) {}

const demoUserIds = new Map<string, string>(
  demoAccounts.map(({ email, id }) => [email, id]),
)

const sessionCookieNames = new Set([
  "better-auth.session_token",
  "__Secure-better-auth.session_token",
  "better-auth-session_token",
  "__Secure-better-auth-session_token",
])

const hasUnambiguousSessionCookie = (headers: Headers) => {
  const cookie = headers.get("cookie")
  if (cookie === null) return true
  // Effect's WebSocket protocol comma-joins repeated header names. Cookie values
  // do not need commas for Better Auth's session token.
  if (cookie.includes(",")) return false
  const seen = new Set<string>()
  for (const part of cookie.split(";")) {
    const name = part.slice(0, part.indexOf("=")).trim()
    if (!sessionCookieNames.has(name)) continue
    if (seen.has(name)) return false
    seen.add(name)
  }
  return seen.size <= 1
}

const isHttpUrl = (value: string, origin: boolean) => {
  try {
    const url = new URL(value)
    return (
      (url.protocol === "http:" || url.protocol === "https:") &&
      url.username.length === 0 &&
      url.password.length === 0 &&
      (!origin ||
        (url.origin === value &&
          url.pathname === "/" &&
          url.search.length === 0 &&
          url.hash.length === 0))
    )
  } catch {
    return false
  }
}

const validateConfig = (config: AuthConfig) => {
  const message =
    config.secret.length < 32
      ? "BETTER_AUTH_SECRET must be at least 32 characters"
      : !isHttpUrl(config.baseURL, false)
        ? "BETTER_AUTH_URL must be an absolute HTTP or HTTPS URL"
        : config.trustedOrigins.length === 0 ||
            config.trustedOrigins.some((origin) => !isHttpUrl(origin, true))
          ? "BETTER_AUTH_TRUSTED_ORIGINS must contain valid HTTP or HTTPS origins"
          : undefined
  return message === undefined
    ? Effect.succeed(config)
    : Effect.fail(new InvalidAuthConfig({ message }))
}

const make = (config: AuthConfig) =>
  Effect.gen(function* () {
    const database = yield* EffectSqlAdapter.make()
    const auth = betterAuth({
      database,
      baseURL: config.baseURL,
      basePath: AUTH_PATH,
      secret: config.secret,
      trustedOrigins: [...config.trustedOrigins],
      user: { modelName: "users" },
      emailAndPassword: {
        enabled: true,
        requireEmailVerification: false,
      },
      session: {
        expiresIn: 30 * 24 * 60 * 60,
        updateAge: 24 * 60 * 60,
        cookieCache: { enabled: false },
      },
      databaseHooks: {
        user: {
          create: {
            before: async (user) => {
              const id = demoUserIds.get(user.email)
              return id === undefined ? false : { data: { ...user, id } }
            },
          },
        },
      },
      disabledPaths: [
        "/sign-up/email",
        "/forget-password",
        "/reset-password",
        "/change-password",
        "/send-verification-email",
        "/verify-email",
        "/update-user",
        "/delete-user",
        "/unlink-account",
        "/link-social",
        "/list-accounts",
      ],
    })
    const bound = EffectSqlAdapter.bind(auth)
    const revocations = yield* PubSub.unbounded<SessionRevocation>()
    const trustedOrigins = new Set(config.trustedOrigins)

    const getSession = Effect.fn("Auth.getSession")(function* (
      headers: Headers,
    ) {
      if (!hasUnambiguousSessionCookie(headers)) return undefined
      const result = yield* bound.use((api) =>
        api.getSession({ headers, query: { disableRefresh: true } }),
      )
      if (result == null) return undefined
      return {
        id: result.session.id,
        expiresAt: result.session.expiresAt,
        user: {
          id: result.user.id,
          name: result.user.name,
          email: result.user.email,
        },
      }
    })

    const handler = Effect.fn("Auth.handler")(function* (request: Request) {
      if (!hasUnambiguousSessionCookie(request.headers)) {
        return Response.json(
          { error: "ambiguous session cookie" },
          { status: 400 },
        )
      }
      const { pathname } = new URL(request.url)
      const authPath = pathname.slice(AUTH_PATH.length)
      const isSessionLookup =
        authPath === "/get-session" && request.method === "GET"
      const isSignIn =
        authPath === "/sign-in/email" && request.method === "POST"
      const isSignOut = authPath === "/sign-out" && request.method === "POST"

      if (!isSessionLookup && !isSignIn && !isSignOut) {
        return new Response(null, { status: 404 })
      }

      const session = isSignOut ? yield* getSession(request.headers) : undefined
      const response = yield* bound.handler(request)
      if (isSignOut && response.ok && session !== undefined) {
        yield* PubSub.publish(revocations, {
          sessionId: session.id,
          userId: session.user.id,
        })
      }
      return response
    })

    const createDemoAccount = Effect.fn("Auth.createDemoAccount")(
      function* (input: {
        readonly email: string
        readonly name: string
        readonly password: string
      }) {
        yield* bound.use((api) =>
          api.signUpEmail({
            body: {
              email: input.email,
              name: input.name,
              password: input.password,
            },
          }),
        )
      },
    )

    return Auth.of({
      handler,
      getSession,
      isTrustedOrigin: (origin) =>
        origin !== undefined && trustedOrigins.has(origin),
      sessionRevocations: Stream.fromPubSub(revocations),
      sessionRevocationSubscription: PubSub.subscribe(revocations),
      createDemoAccount,
    })
  })

export const layer = (config: AuthConfig) =>
  Layer.effect(Auth, Effect.flatMap(validateConfig(config), make))

const trustedOriginsFrom = (value: string) =>
  value
    .split(",")
    .map((origin) => origin.trim())
    .filter((origin) => origin.length > 0)

export const configFromEnvironment = Effect.gen(function* () {
  const secret = yield* RuntimeConfig.Redacted("BETTER_AUTH_SECRET")
  const baseURL = yield* RuntimeConfig.String("BETTER_AUTH_URL")
  const origins = yield* RuntimeConfig.String("BETTER_AUTH_TRUSTED_ORIGINS")
  const trustedOrigins = trustedOriginsFrom(origins)
  const config = {
    secret: Redacted.value(secret),
    baseURL,
    trustedOrigins,
  } satisfies AuthConfig
  return yield* validateConfig(config)
})
