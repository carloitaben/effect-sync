import { and, desc, eq } from "drizzle-orm"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Http from "effect/http"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import { Roles } from "../dev/fixtures.ts"
import { Database } from "./db/Database.ts"
import {
  characterAccess,
  characterProjection,
  identities,
  syncRejections,
  users,
} from "./db/schema.ts"

/**
 * DEV ONLY: the `dev_user` cookie *is* the authentication. Anyone can pick any user.
 * It exists so that users have distinct server-side identities; it is not security.
 */
export const DEV_USER_COOKIE = "dev_user"

class NotLoggedIn extends Data.TaggedError("NotLoggedIn") {}

const findUser = (userId: string) =>
  Effect.gen(function* () {
    const db = yield* Database
    const [user] = yield* db.select().from(users).where(eq(users.id, userId))
    return user
  })

const currentUser = Effect.gen(function* () {
  const request = yield* Http.HttpServerRequest.HttpServerRequest
  const userId = request.cookies[DEV_USER_COOKIE]
  const user = userId === undefined ? undefined : yield* findUser(userId)
  if (user === undefined) return yield* new NotLoggedIn()
  return user
})

const json = (body: unknown, status = 200) =>
  Http.HttpServerResponse.jsonUnsafe(body, { status })
const unauthorized = <A, E, R>(effect: Effect.Effect<A, E | NotLoggedIn, R>) =>
  Effect.catchTag(effect, "NotLoggedIn", () =>
    Effect.succeed(json({ error: "not logged in" }, 401)),
  )

const Login = Http.HttpRouter.add(
  "POST",
  "/dev/login",
  Effect.gen(function* () {
    const { userId } = yield* Http.HttpServerRequest.schemaBodyJson(
      Schema.Struct({ userId: Schema.String }),
    )
    const user = yield* findUser(userId)
    if (user === undefined) return json({ error: "unknown user" }, 404)
    return yield* Http.HttpServerResponse.setCookie(
      json(user),
      DEV_USER_COOKIE,
      user.id,
      {
        httpOnly: true,
        path: "/",
        sameSite: "lax",
      },
    )
  }),
)

const Me = Http.HttpRouter.add(
  "GET",
  "/me",
  Effect.gen(function* () {
    const user = yield* currentUser
    const db = yield* Database
    const access = yield* db
      .select({
        characterId: characterAccess.characterId,
        role: characterAccess.role,
      })
      .from(characterAccess)
      .where(eq(characterAccess.userId, user.id))
    return json({ user, access })
  }).pipe(unauthorized),
)

const Users = Http.HttpRouter.add(
  "GET",
  "/users",
  Effect.gen(function* () {
    const db = yield* Database
    return json(yield* db.select().from(users))
  }),
)

/**
 * Binds an EventLog identity (one per user per browser) to the logged-in user.
 * authorizeIdentity later only accepts identities registered here, with this signing key.
 */
const RegisterIdentity = Http.HttpRouter.add(
  "POST",
  "/identities",
  Effect.gen(function* () {
    const user = yield* currentUser
    const body = yield* Http.HttpServerRequest.schemaBodyJson(
      Schema.Struct({
        publicKey: Schema.String,
        signingPublicKey: Schema.String,
      }),
    )
    const db = yield* Database
    yield* db
      .insert(identities)
      .values({ ...body, userId: user.id, createdAt: new Date() })
      .onConflictDoNothing()
    const [bound] = yield* db
      .select()
      .from(identities)
      .where(eq(identities.publicKey, body.publicKey))
    if (
      bound?.userId !== user.id ||
      bound.signingPublicKey !== body.signingPublicKey
    ) {
      return json(
        { error: "identity already bound to another user or key" },
        409,
      )
    }
    return json({ ok: true })
  }).pipe(unauthorized),
)

const Rejections = Http.HttpRouter.add(
  "GET",
  "/sync/rejections",
  Effect.gen(function* () {
    const { storeId } = yield* Http.HttpServerRequest.schemaSearchParams(
      Schema.Struct({ storeId: Schema.String }),
    )
    const db = yield* Database
    const rows = yield* db
      .select()
      .from(syncRejections)
      .where(eq(syncRejections.storeId, storeId))
      .orderBy(desc(syncRejections.lastAt))
      .limit(20)
    return json(rows)
  }),
)

/** Server projection, for debugging and tests. */
const CharacterProjection = Http.HttpRouter.add(
  "GET",
  "/characters/:id",
  Effect.gen(function* () {
    const { id } = yield* Http.HttpRouter.schemaParams(
      Schema.Struct({ id: Schema.String }),
    )
    const db = yield* Database
    const [row] = yield* db
      .select()
      .from(characterProjection)
      .where(eq(characterProjection.id, id))
    return row === undefined ? json({ error: "not found" }, 404) : json(row)
  }),
)

/** DEV ONLY: grant or revoke write access (Scenario I). */
const Permissions = Http.HttpRouter.add(
  "POST",
  "/dev/permissions",
  Effect.gen(function* () {
    const body = yield* Http.HttpServerRequest.schemaBodyJson(
      Schema.Struct({
        characterId: Schema.String,
        userId: Schema.String,
        role: Schema.Literals(Roles),
      }),
    )
    const db = yield* Database
    yield* db
      .update(characterAccess)
      .set({ role: body.role })
      .where(
        and(
          eq(characterAccess.characterId, body.characterId),
          eq(characterAccess.userId, body.userId),
        ),
      )
    return json(body)
  }),
)

export const SYNC_PATH = "/eventlog"

/**
 * The sync socket requires a logged-in dev user before the EventLog handshake. Global,
 * because a route-scoped middleware can't reach request-level services like Database
 * without extra plumbing.
 */
const RequireLoginForSync = Http.HttpRouter.middleware(
  (httpEffect) =>
    Effect.gen(function* () {
      const request = yield* Http.HttpServerRequest.HttpServerRequest
      if (!request.url.startsWith(SYNC_PATH)) return yield* httpEffect
      return yield* unauthorized(Effect.andThen(currentUser, httpEffect))
    }),
  { global: true },
)

const Cors = Http.HttpRouter.middleware(
  Http.HttpMiddleware.cors({
    allowedOrigins: (origin) =>
      /^http:\/\/(localhost|127\.0\.0\.1):\d+$/.test(origin),
    allowedHeaders: ["content-type"],
    credentials: true,
  }),
  { global: true },
)

export const HttpRoutes = Layer.mergeAll(
  Login,
  Me,
  Users,
  RegisterIdentity,
  Rejections,
  CharacterProjection,
  Permissions,
  RequireLoginForSync,
  Cors,
)
