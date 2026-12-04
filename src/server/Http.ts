import { and, desc, eq } from "drizzle-orm"
import * as Clock from "effect/Clock"
import * as Data from "effect/Data"
import * as DateTime from "effect/DateTime"
import * as Effect from "effect/Effect"
import * as Http from "effect/http"
import * as Layer from "effect/Layer"
import * as Schema from "effect/Schema"
import * as SqlSchema from "effect/sql/SqlSchema"
import { AccessRole } from "../auth/AccessRole.ts"
import * as Auth from "../auth/Auth.ts"
import { CharacterStatus } from "../character/Character.ts"
import { characterIdFromStoreId } from "../character/Character.ts"
import { DirectoryQuery } from "../directory/Directory.ts"
import { userIdFromPreferenceStoreId } from "../preferences/Preferences.ts"
import { Database } from "./db/Database.ts"
import {
  characterAccess,
  characterProjection,
  identities,
  syncRejections,
  users,
} from "./db/schema.ts"
import { queryDirectory } from "./directory/query.ts"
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
    const accessFor = SqlSchema.findOneOption({
      Request: Schema.Struct({
        characterId: Schema.String,
        userId: Schema.String,
      }),
      Result: Schema.Struct({ role: AccessRole }),
      execute: ({ characterId, userId }) =>
        db
          .select({ role: characterAccess.role })
          .from(characterAccess)
          .where(
            and(
              eq(characterAccess.characterId, characterId),
              eq(characterAccess.userId, userId),
            ),
          ),
    })
    const access = yield* accessFor({ characterId, userId })
    return access._tag === "Some" ? access.value.role : undefined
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
    const accessForUser = SqlSchema.findAll({
      Request: Schema.Struct({ userId: Schema.String }),
      Result: Schema.Struct({
        characterId: Schema.String,
        role: AccessRole,
      }),
      execute: ({ userId }) =>
        db
          .select({
            characterId: characterAccess.characterId,
            role: characterAccess.role,
          })
          .from(characterAccess)
          .where(eq(characterAccess.userId, userId)),
    })
    const access = yield* accessForUser({ userId: session.user.id })
    return json({ user: session.user, access })
  }).pipe(unauthorized),
)

const Users = Http.HttpRouter.add(
  "GET",
  "/users",
  Effect.gen(function* () {
    const session = yield* currentSession
    const db = yield* Database
    const ownedCharacter = SqlSchema.findOneOption({
      Request: Schema.Struct({ userId: Schema.String }),
      Result: Schema.Struct({ characterId: Schema.String }),
      execute: ({ userId }) =>
        db
          .select({ characterId: characterAccess.characterId })
          .from(characterAccess)
          .where(
            and(
              eq(characterAccess.userId, userId),
              eq(characterAccess.role, "owner"),
            ),
          )
          .limit(1),
    })
    const owned = yield* ownedCharacter({ userId: session.user.id })
    if (owned._tag === "None") return forbidden()
    const allUsers = SqlSchema.findAll({
      Request: Schema.Struct({}),
      Result: Schema.Struct({
        id: Schema.String,
        name: Schema.String,
        email: Schema.String,
      }),
      execute: () =>
        db
          .select({ id: users.id, name: users.name, email: users.email })
          .from(users),
    })
    const result = yield* allUsers({})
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
    const registerAndReadIdentity = SqlSchema.findAll({
      Request: Schema.Struct({
        publicKey: Schema.String,
        signingPublicKey: Schema.String,
        userId: Schema.String,
        createdAt: Schema.Date,
      }),
      Result: Schema.Struct({
        publicKey: Schema.String,
        userId: Schema.String,
        signingPublicKey: Schema.String,
        createdAt: Schema.Date,
      }),
      execute: (request) =>
        Effect.flatMap(
          db.insert(identities).values(request).onConflictDoNothing(),
          () =>
            db
              .select()
              .from(identities)
              .where(eq(identities.publicKey, request.publicKey)),
        ),
    })
    const timestamp = yield* Clock.currentTimeMillis
    const boundRows = yield* registerAndReadIdentity({
      ...body,
      userId: session.user.id,
      createdAt: DateTime.toDateUtc(DateTime.makeUnsafe(timestamp)),
    })
    const [bound] = boundRows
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
    const rejectionsForStore = SqlSchema.findAll({
      Request: Schema.Struct({ storeId: Schema.String, userId: Schema.String }),
      Result: Schema.Struct({
        publicKey: Schema.String,
        storeId: Schema.String,
        userId: Schema.NullOr(Schema.String),
        entryCount: Schema.Int,
        reason: Schema.String,
        attempts: Schema.Int,
        firstAt: Schema.Date,
        lastAt: Schema.Date,
      }),
      execute: ({ storeId, userId }) =>
        db
          .select()
          .from(syncRejections)
          .where(
            and(
              eq(syncRejections.storeId, storeId),
              eq(syncRejections.userId, userId),
            ),
          )
          .orderBy(desc(syncRejections.lastAt))
          .limit(20),
    })
    const rows = yield* rejectionsForStore({
      storeId,
      userId: session.user.id,
    })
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
    const projectionForId = SqlSchema.findOneOption({
      Request: Schema.Struct({ id: Schema.String }),
      Result: Schema.Struct({
        id: Schema.String,
        name: Schema.String,
        species: Schema.String,
        status: CharacterStatus,
        isArchived: Schema.Boolean,
      }),
      execute: ({ id }) =>
        db
          .select()
          .from(characterProjection)
          .where(eq(characterProjection.id, id)),
    })
    const row = yield* projectionForId({ id })
    return row._tag === "None"
      ? json({ error: "not found" }, 404)
      : json(row.value)
  }).pipe(unauthorized),
)

/**
 * Authenticated directory read. The response tag distinguishes a complete membership
 * snapshot from a query result; userId binds either result to its authenticated actor.
 */
const Directory = Http.HttpRouter.add(
  "GET",
  "/directory",
  Effect.gen(function* () {
    const session = yield* currentSession
    const raw = yield* Http.HttpServerRequest.schemaSearchParams(
      Schema.Struct({
        search: Schema.optional(Schema.String),
        status: Schema.optional(Schema.String),
        isArchived: Schema.optional(Schema.String),
        sort: Schema.optional(Schema.String),
        direction: Schema.optional(Schema.String),
      }),
    )
    if (
      raw.isArchived !== undefined &&
      raw.isArchived !== "true" &&
      raw.isArchived !== "false"
    ) {
      return json({ error: "invalid directory query" }, 400)
    }
    const decoded = Schema.decodeUnknownOption(DirectoryQuery)({
      ...raw,
      ...(raw.isArchived === undefined
        ? {}
        : { isArchived: raw.isArchived === "true" }),
    })
    if (decoded._tag === "None") {
      return json({ error: "invalid directory query" }, 400)
    }
    const query = decoded.value
    const db = yield* Database
    const rows = yield* queryDirectory(db, session.user.id, query)
    return json(
      Object.keys(raw).length === 0
        ? { _tag: "Snapshot", userId: session.user.id, rows }
        : { _tag: "Query", userId: session.user.id, rows },
    )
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
    const userForId = SqlSchema.findOneOption({
      Request: Schema.Struct({ id: Schema.String }),
      Result: Schema.Struct({ id: Schema.String }),
      execute: ({ id }) =>
        db.select({ id: users.id }).from(users).where(eq(users.id, id)),
    })
    const targetUser = yield* userForId({ id: body.userId })
    if (targetUser._tag === "None") {
      return json({ error: "user not found" }, 404)
    }
    const previousRole = SqlSchema.findOneOption({
      Request: Schema.Struct({
        characterId: Schema.String,
        userId: Schema.String,
      }),
      Result: Schema.Struct({ role: AccessRole }),
      execute: ({ characterId, userId }) =>
        db
          .select({ role: characterAccess.role })
          .from(characterAccess)
          .where(
            and(
              eq(characterAccess.characterId, characterId),
              eq(characterAccess.userId, userId),
            ),
          ),
    })
    const previousAccess = yield* previousRole({
      characterId: body.characterId,
      userId: body.userId,
    })
    if (previousAccess._tag === "Some" && previousAccess.value.role === "owner")
      return forbidden()
    const setPermission = SqlSchema.void({
      Request: Schema.Struct({
        characterId: Schema.String,
        userId: Schema.String,
        role: AccessRole,
      }),
      execute: ({ characterId, userId, role }) =>
        db
          .insert(characterAccess)
          .values({ characterId, userId, role })
          .onConflictDoUpdate({
            target: [characterAccess.characterId, characterAccess.userId],
            set: { role },
          }),
    })
    yield* setPermission(body)
    if (
      previousAccess._tag === "None" ||
      previousAccess.value.role !== body.role
    ) {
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
    const removeAccess = SqlSchema.findAll({
      Request: Schema.Struct({
        characterId: Schema.String,
        userId: Schema.String,
      }),
      Result: Schema.Struct({ characterId: Schema.String }),
      execute: ({ characterId, userId }) =>
        db
          .delete(characterAccess)
          .where(
            and(
              eq(characterAccess.characterId, characterId),
              eq(characterAccess.userId, userId),
            ),
          )
          .returning({ characterId: characterAccess.characterId }),
    })
    const removed = yield* removeAccess(body)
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
  Directory,
  Permissions,
  RemovePermission,
  RequireSessionForSync,
)
