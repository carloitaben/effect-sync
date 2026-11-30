import { and, desc, eq } from "drizzle-orm"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Http from "effect/http"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as Auth from "../auth/Auth.ts"
import { characterIdFromStoreId } from "../character/Character.ts"
import { userIdFromPreferenceStoreId } from "../preferences/Preferences.ts"
import { Database } from "./db/Database.ts"
import {
  characterAccess,
  characterProjection,
  identities,
  syncRejections,
  users,
} from "./db/schema.ts"
import * as SessionRpc from "./SessionRpc.ts"

export const SYNC_PATH = "/eventlog"

class NotLoggedIn extends Data.TaggedError("NotLoggedIn") {}

const currentSession = Effect.gen(function* () {
  const request = yield* Http.HttpServerRequest.HttpServerRequest
  const webRequest = yield* Http.HttpServerRequest.toWeb(request)
  const auth = yield* Auth.Auth
  const session = yield* auth.getSession(webRequest.headers)
  if (session === undefined) return yield* new NotLoggedIn()
  return session
})

const json = (body: unknown, status = 200) =>
  Http.HttpServerResponse.jsonUnsafe(body, { status })
const unauthorized = <A, E, R>(effect: Effect.Effect<A, E | NotLoggedIn, R>) =>
  Effect.catchTag(effect, "NotLoggedIn", () =>
    Effect.succeed(json({ error: "not logged in" }, 401)),
  )
const forbidden = () => json({ error: "forbidden" }, 403)

const roleFor = (
  db: Database["Service"],
  userId: string,
  characterId: string,
) =>
  Effect.gen(function* () {
    const [access] = yield* db
      .select({ role: characterAccess.role })
      .from(characterAccess)
      .where(
        and(
          eq(characterAccess.characterId, characterId),
          eq(characterAccess.userId, userId),
        ),
      )
    return access?.role
  })

const AuthHandler = Layer.unwrap(
  Effect.gen(function* () {
    const auth = yield* Auth.Auth
    return Http.HttpRouter.add(
      "*",
      `${Auth.AUTH_PATH}/*`,
      Effect.gen(function* () {
        const request = yield* Http.HttpServerRequest.HttpServerRequest
        const webRequest = yield* Http.HttpServerRequest.toWeb(request)
        const response = yield* auth.handler(webRequest)
        return Http.HttpServerResponse.fromWeb(response)
      }),
    )
  }),
)

const Me = Http.HttpRouter.add(
  "GET",
  "/me",
  Effect.gen(function* () {
    const session = yield* currentSession
    const db = yield* Database
    const access = yield* db
      .select({
        characterId: characterAccess.characterId,
        role: characterAccess.role,
      })
      .from(characterAccess)
      .where(eq(characterAccess.userId, session.user.id))
    return json({ user: session.user, access })
  }).pipe(unauthorized),
)

const Users = Http.HttpRouter.add(
  "GET",
  "/users",
  Effect.gen(function* () {
    const session = yield* currentSession
    const db = yield* Database
    const [owned] = yield* db
      .select({ characterId: characterAccess.characterId })
      .from(characterAccess)
      .where(
        and(
          eq(characterAccess.userId, session.user.id),
          eq(characterAccess.role, "owner"),
        ),
      )
      .limit(1)
    if (owned === undefined) return forbidden()
    const result = yield* db
      .select({ id: users.id, name: users.name, email: users.email })
      .from(users)
    return json(result)
  }).pipe(unauthorized),
)

/**
 * Binds an EventLog identity to the currently authenticated user. Client-supplied user
 * IDs are never accepted here.
 */
const RegisterIdentity = Http.HttpRouter.add(
  "POST",
  "/identities",
  Effect.gen(function* () {
    const session = yield* currentSession
    const body = yield* Http.HttpServerRequest.schemaBodyJson(
      Schema.Struct({
        publicKey: Schema.String,
        signingPublicKey: Schema.String,
      }),
    )
    const db = yield* Database
    yield* db
      .insert(identities)
      .values({
        ...body,
        userId: session.user.id,
        createdAt: new Date(),
      })
      .onConflictDoNothing()
    const [bound] = yield* db
      .select()
      .from(identities)
      .where(eq(identities.publicKey, body.publicKey))
    if (
      bound?.userId !== session.user.id ||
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
    const session = yield* currentSession
    const { storeId } = yield* Http.HttpServerRequest.schemaSearchParams(
      Schema.Struct({ storeId: Schema.String }),
    )
    const db = yield* Database
    const characterId = characterIdFromStoreId(storeId)
    const preferenceUserId = userIdFromPreferenceStoreId(storeId)
    const authorized =
      characterId !== undefined
        ? (yield* roleFor(db, session.user.id, characterId)) !== undefined
        : preferenceUserId === session.user.id
    if (!authorized) return forbidden()
    const rows = yield* db
      .select()
      .from(syncRejections)
      .where(
        and(
          eq(syncRejections.storeId, storeId),
          eq(syncRejections.userId, session.user.id),
        ),
      )
      .orderBy(desc(syncRejections.lastAt))
      .limit(20)
    return json(rows)
  }).pipe(unauthorized),
)

/** Server projection, for debugging and tests. */
const CharacterProjection = Http.HttpRouter.add(
  "GET",
  "/characters/:id",
  Effect.gen(function* () {
    const session = yield* currentSession
    const { id } = yield* Http.HttpRouter.schemaParams(
      Schema.Struct({ id: Schema.String }),
    )
    const db = yield* Database
    const role = yield* roleFor(db, session.user.id, id)
    if (role === undefined) return forbidden()
    const [row] = yield* db
      .select()
      .from(characterProjection)
      .where(eq(characterProjection.id, id))
    return row === undefined ? json({ error: "not found" }, 404) : json(row)
  }).pipe(unauthorized),
)

/** Only an owner of the character may change its access table. */
const Permissions = Http.HttpRouter.add(
  "POST",
  "/dev/permissions",
  Effect.gen(function* () {
    const session = yield* currentSession
    const body = yield* Http.HttpServerRequest.schemaBodyJson(
      Schema.Struct({
        characterId: Schema.String,
        userId: Schema.String,
        role: Schema.Literals(["editor", "viewer"]),
      }),
    )
    const db = yield* Database
    const actorRole = yield* roleFor(db, session.user.id, body.characterId)
    if (actorRole !== "owner") return forbidden()
    const [targetUser] = yield* db
      .select({ id: users.id })
      .from(users)
      .where(eq(users.id, body.userId))
    if (targetUser === undefined) {
      return json({ error: "user not found" }, 404)
    }
    const [previousAccess] = yield* db
      .select({ role: characterAccess.role })
      .from(characterAccess)
      .where(
        and(
          eq(characterAccess.characterId, body.characterId),
          eq(characterAccess.userId, body.userId),
        ),
      )
    if (previousAccess?.role === "owner") return forbidden()
    yield* db
      .insert(characterAccess)
      .values(body)
      .onConflictDoUpdate({
        target: [characterAccess.characterId, characterAccess.userId],
        set: { role: body.role },
      })
    if (previousAccess?.role !== body.role) {
      const sessionRpc = yield* SessionRpc.Control
      yield* sessionRpc.revokeCharacterAccess({
        characterId: body.characterId,
        userId: body.userId,
      })
    }
    return json(body)
  }).pipe(unauthorized),
)

/** Only an owner of the character may remove access. */
const RemovePermission = Http.HttpRouter.add(
  "DELETE",
  "/dev/permissions",
  Effect.gen(function* () {
    const session = yield* currentSession
    const body = yield* Http.HttpServerRequest.schemaBodyJson(
      Schema.Struct({
        characterId: Schema.String,
        userId: Schema.String,
      }),
    )
    const db = yield* Database
    const actorRole = yield* roleFor(db, session.user.id, body.characterId)
    if (actorRole !== "owner") return forbidden()
    const targetRole = yield* roleFor(db, body.userId, body.characterId)
    if (targetRole === "owner") return forbidden()
    const removed = yield* db
      .delete(characterAccess)
      .where(
        and(
          eq(characterAccess.characterId, body.characterId),
          eq(characterAccess.userId, body.userId),
        ),
      )
      .returning({ characterId: characterAccess.characterId })
    if (removed.length === 0) {
      return json({ error: "access entry not found" }, 404)
    }
    const sessionRpc = yield* SessionRpc.Control
    yield* sessionRpc.revokeCharacterAccess({
      characterId: body.characterId,
      userId: body.userId,
    })
    return json(body)
  }).pipe(unauthorized),
)

/** Authenticate the socket upgrade; the RPC middleware revalidates every operation. */
const RequireSessionForSync = Http.HttpRouter.middleware(
  (httpEffect) =>
    Effect.gen(function* () {
      const request = yield* Http.HttpServerRequest.HttpServerRequest
      if (!request.url.startsWith(SYNC_PATH)) return yield* httpEffect
      const webRequest = yield* Http.HttpServerRequest.toWeb(request)
      if (webRequest.headers.has("authorization")) {
        return json({ error: "not logged in" }, 401)
      }
      const auth = yield* Auth.Auth
      const origin = webRequest.headers.get("origin") ?? undefined
      if (!auth.isTrustedOrigin(origin)) {
        return json({ error: "untrusted origin" }, 403)
      }
      return yield* unauthorized(Effect.andThen(currentSession, httpEffect))
    }),
  { global: true },
)

export const corsLayer = (trustedOrigins: ReadonlyArray<string>) =>
  Http.HttpRouter.middleware(
    Http.HttpMiddleware.cors({
      allowedOrigins: (origin) => trustedOrigins.includes(origin),
      allowedHeaders: ["content-type", "authorization", "x-requested-with"],
      credentials: true,
    }),
    { global: true },
  )

export const HttpRoutes = Layer.mergeAll(
  AuthHandler,
  Me,
  Users,
  RegisterIdentity,
  Rejections,
  CharacterProjection,
  Permissions,
  RemovePermission,
  RequireSessionForSync,
)
