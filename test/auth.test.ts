import { createServer as createTcpServer } from "node:net"
import { describe, expect, it } from "@effect/vitest"
import { and, eq } from "drizzle-orm"
import * as Context from "effect/Context"
import * as DateTime from "effect/DateTime"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Queue from "effect/Queue"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Stream from "effect/Stream"
import * as Auth from "../src/auth/Auth.ts"
import { demoAccounts } from "../src/auth/demoAccounts.ts"
import { ApplicationReplicaImplementationLayer } from "../src/server/ApplicationReplicaServer.ts"
import * as Database from "../src/server/db/Database.ts"
import {
  characterAccess,
  characterProjection,
  sessions,
  syncRejections,
} from "../src/server/db/schema.ts"
import * as Server from "../src/server/Server.ts"
import { prepareDatabase, tempDbFile, testAuthConfig } from "./harness.ts"

const availablePort = Effect.tryPromise({
  try: () =>
    new Promise<number>((resolve, reject) => {
      const server = createTcpServer()
      server.once("error", reject)
      server.listen(0, "127.0.0.1", () => {
        const address = server.address()
        if (address === null || typeof address === "string") {
          server.close()
          reject(new Error("could not reserve an HTTP test port"))
          return
        }
        server.close((error) =>
          error === undefined ? resolve(address.port) : reject(error),
        )
      })
    }),
  catch: (cause) => cause,
})

const startHttpServer = Effect.gen(function* () {
  const filename = tempDbFile()
  yield* prepareDatabase(filename)
  const port = yield* availablePort
  const baseURL = `http://localhost:${port}`
  const scope = yield* Scope.make()
  const context = yield* Layer.buildWithScope(
    Server.layer(
      {
        filename,
        port,
        auth: { ...testAuthConfig, baseURL },
      },
      ApplicationReplicaImplementationLayer,
    ),
    scope,
  )
  return {
    baseURL,
    auth: Context.get(context, Auth.Auth),
    db: Context.get(context, Database.Database),
    close: Scope.close(scope, Exit.void),
  }
})

type TestHttpServer = Effect.Success<typeof startHttpServer>

const withHttpServer = <A, E>(
  use: (server: TestHttpServer) => Effect.Effect<A, E, Scope.Scope>,
) =>
  Effect.scoped(
    Effect.acquireRelease(startHttpServer, (server) => server.close).pipe(
      Effect.flatMap(use),
    ),
  )

const cookieHeader = (response: Response) =>
  response.headers
    .getSetCookie()
    .map((cookie) => cookie.split(";", 1)[0])
    .join("; ")

const signIn = async (
  baseURL: string,
  account: (typeof demoAccounts)[number],
) => {
  const response = await fetch(`${baseURL}${Auth.AUTH_PATH}/sign-in/email`, {
    method: "POST",
    headers: {
      origin: "http://localhost:3000",
      "content-type": "application/json",
    },
    body: JSON.stringify({
      email: account.email,
      password: account.password,
    }),
  })
  expect(response.status).toBe(200)
  const body = await response.json()
  const result = Schema.decodeUnknownSync(SignInResponse)(body)
  expect(result.user).toMatchObject({
    id: account.id,
    email: account.email,
  })
  const setCookies = response.headers.getSetCookie()
  expect(setCookies.join(";")).toContain("HttpOnly")
  expect(setCookies.join(";")).toContain("SameSite=Lax")
  const cookie = cookieHeader(response)
  expect(cookie).not.toBe("")
  return cookie
}

const SignInResponse = Schema.Struct({
  token: Schema.String,
  user: Schema.Struct({
    id: Schema.String,
    email: Schema.String,
  }),
})

const SessionResponse = Schema.Struct({
  session: Schema.Struct({
    id: Schema.String,
    expiresAt: Schema.String,
    updatedAt: Schema.String,
  }),
  user: Schema.Struct({
    id: Schema.String,
    email: Schema.String,
  }),
})

const MeResponse = Schema.Struct({
  user: Schema.Struct({ id: Schema.String }),
  access: Schema.Array(
    Schema.Struct({
      characterId: Schema.String,
      role: Schema.Literals(["owner", "editor", "viewer"]),
    }),
  ),
})

const ListedUser = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  email: Schema.String,
})

describe("server authentication", () => {
  it.live(
    "uses seeded accounts, validates DB sessions, renews sessions, and publishes logout revocation",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const events = yield* Queue.unbounded<Auth.SessionRevocation>()
          yield* server.auth.sessionRevocations.pipe(
            Stream.runForEach((event: Auth.SessionRevocation) =>
              Queue.offer(events, event),
            ),
            Effect.forkScoped,
          )
          const cookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const response = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}${Auth.AUTH_PATH}/get-session`, {
              headers: {
                origin: "http://localhost:3000",
                cookie,
              },
            }),
          )
          expect(response.status).toBe(200)
          const sessionResult = yield* Effect.flatMap(
            Effect.tryPromise(() => response.json()),
            Schema.decodeUnknownEffect(SessionResponse),
          )
          expect(sessionResult.user).toMatchObject({
            id: "alice",
            email: "alice@example.test",
          })
          const expiresAt = Date.parse(sessionResult.session.expiresAt)
          expect(expiresAt).toBeGreaterThan(
            Date.now() + 29 * 24 * 60 * 60 * 1000,
          )
          expect(expiresAt).toBeLessThan(Date.now() + 31 * 24 * 60 * 60 * 1000)

          const now = Date.now()
          const nearExpiry = now + 28 * 24 * 60 * 60 * 1000
          yield* server.db
            .update(sessions)
            .set({
              updatedAt: new Date(now - 2 * 24 * 60 * 60 * 1000).toISOString(),
              expiresAt: new Date(nearExpiry).toISOString(),
            })
            .where(eq(sessions.id, sessionResult.session.id))
          const renewedResponse = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}${Auth.AUTH_PATH}/get-session`, {
              headers: {
                origin: "http://localhost:3000",
                cookie,
              },
            }),
          )
          const renewed = yield* Effect.flatMap(
            Effect.tryPromise(() => renewedResponse.json()),
            Schema.decodeUnknownEffect(SessionResponse),
          )
          expect(Date.parse(renewed.session.expiresAt)).toBeGreaterThan(
            nearExpiry + 24 * 60 * 60 * 1000,
          )

          yield* server.db
            .update(sessions)
            .set({ expiresAt: new Date(0).toISOString() })
            .where(eq(sessions.id, sessionResult.session.id))
          const expired = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}${Auth.AUTH_PATH}/get-session`, {
              headers: {
                origin: "http://localhost:3000",
                cookie,
              },
            }),
          )
          expect(yield* Effect.tryPromise(() => expired.json())).toBeNull()
          const meAfterExpiry = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/me`, { headers: { cookie } }),
          )
          expect(meAfterExpiry.status).toBe(401)

          const freshCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const logout = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}${Auth.AUTH_PATH}/sign-out`, {
              method: "POST",
              headers: {
                origin: "http://localhost:3000",
                cookie: freshCookie,
              },
            }),
          )
          expect(logout.status).toBe(200)
          expect(
            yield* Effect.flatMap(
              Effect.tryPromise(() => logout.json()),
              Schema.decodeUnknownEffect(
                Schema.Struct({ success: Schema.Boolean }),
              ),
            ),
          ).toEqual({ success: true })
          expect(yield* Queue.take(events)).toMatchObject({
            sessionId: expect.any(String),
            userId: "alice",
          })
          const meAfterLogout = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/me`, {
              headers: { cookie: freshCookie },
            }),
          )
          expect(meAfterLogout.status).toBe(401)
        }),
      ),
  )

  it.live("blocks unauthenticated debug routes and disables signup", () =>
    withHttpServer((server) =>
      Effect.gen(function* () {
        const preflight = yield* Effect.tryPromise(() =>
          fetch(`${server.baseURL}/me`, {
            method: "OPTIONS",
            headers: {
              origin: "http://localhost:3000",
              "access-control-request-method": "GET",
              "access-control-request-headers": "content-type",
            },
          }),
        )
        expect(preflight.headers.get("access-control-allow-origin")).toBe(
          "http://localhost:3000",
        )
        expect(preflight.headers.get("access-control-allow-credentials")).toBe(
          "true",
        )

        const unauthorizedRoutes = [
          ["/me", "GET"],
          ["/users", "GET"],
          ["/identities", "POST"],
          ["/sync/rejections?storeId=character%3Afox", "GET"],
          ["/characters/fox", "GET"],
          ["/dev/permissions", "POST"],
          ["/eventlog", "GET"],
        ] as const
        for (const [path, method] of unauthorizedRoutes) {
          const response = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}${path}`, {
              method,
              headers: {
                ...(method === "POST"
                  ? { "content-type": "application/json" }
                  : {}),
                ...(path === "/eventlog"
                  ? { origin: "http://localhost:3000" }
                  : {}),
              },
              ...(method === "POST"
                ? {
                    body: "{}",
                  }
                : {}),
            }),
          )
          expect(response.status, path).toBe(401)
        }

        for (const path of [
          "/sign-up/email",
          "/forget-password",
          "/reset-password",
          "/change-password",
          "/update-user",
          "/delete-user",
        ]) {
          const response = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}${Auth.AUTH_PATH}${path}`, {
              method: "POST",
              headers: {
                origin: "http://localhost:3000",
                "content-type": "application/json",
              },
              body: "{}",
            }),
          )
          expect(response.status, path).toBe(404)
        }
      }),
    ),
  )

  it.live(
    "limits user listing and permission management to character owners",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const ownerCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const editorCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[1]),
          )
          const viewerCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[2]),
          )

          for (const [cookie, role] of [
            [ownerCookie, "owner"],
            [editorCookie, "editor"],
            [viewerCookie, "viewer"],
          ] as const) {
            const me = yield* Effect.tryPromise(() =>
              fetch(`${server.baseURL}/me`, { headers: { cookie } }),
            )
            expect(me.status).toBe(200)
            const body = yield* Effect.flatMap(
              Effect.tryPromise(() => me.json()),
              Schema.decodeUnknownEffect(MeResponse),
            )
            expect(body.access).toContainEqual({ characterId: "fox", role })
          }

          const listedUsers = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/users`, {
              headers: { cookie: ownerCookie },
            }),
          )
          expect(listedUsers.status).toBe(200)
          const listed = yield* Effect.flatMap(
            Effect.tryPromise(() => listedUsers.json()),
            Schema.decodeUnknownEffect(Schema.Array(ListedUser)),
          )
          expect(listed).toHaveLength(3)
          for (const user of listed) {
            expect(Object.keys(user).sort()).toEqual(["email", "id", "name"])
          }

          for (const cookie of [editorCookie, viewerCookie]) {
            const listResponse = yield* Effect.tryPromise(() =>
              fetch(`${server.baseURL}/users`, { headers: { cookie } }),
            )
            expect(listResponse.status).toBe(403)
            const permissionResponse = yield* Effect.tryPromise(() =>
              fetch(`${server.baseURL}/dev/permissions`, {
                method: "POST",
                headers: {
                  cookie,
                  origin: "http://localhost:3000",
                  "content-type": "application/json",
                },
                body: JSON.stringify({
                  characterId: "fox",
                  userId: "charlie",
                  role: "editor",
                }),
              }),
            )
            expect(permissionResponse.status).toBe(403)
          }

          const changed = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/dev/permissions`, {
              method: "POST",
              headers: {
                cookie: ownerCookie,
                origin: "http://localhost:3000",
                "content-type": "application/json",
              },
              body: JSON.stringify({
                characterId: "fox",
                userId: "charlie",
                role: "editor",
              }),
            }),
          )
          expect(changed.status).toBe(200)
          const [charlieAccess] = yield* server.db
            .select()
            .from(characterAccess)
            .where(
              and(
                eq(characterAccess.userId, "charlie"),
                eq(characterAccess.characterId, "fox"),
              ),
            )
          expect(charlieAccess?.role).toBe("editor")
        }),
      ),
  )

  it.live("decodes persisted rejection timestamps through the HTTP query", () =>
    withHttpServer((server) =>
      Effect.gen(function* () {
        const cookie = yield* Effect.tryPromise(() =>
          signIn(server.baseURL, demoAccounts[0]),
        )
        const timestamp = Date.UTC(2026, 0, 2, 3, 4, 5)
        yield* server.db.insert(syncRejections).values({
          publicKey: "test-device",
          storeId: "character:fox",
          userId: "alice",
          entryCount: 1,
          reason: "test",
          attempts: 1,
          firstAt: DateTime.toDateUtc(DateTime.makeUnsafe(timestamp)),
          lastAt: DateTime.toDateUtc(DateTime.makeUnsafe(timestamp)),
        })

        const response = yield* Effect.tryPromise(() =>
          fetch(`${server.baseURL}/sync/rejections?storeId=character%3Afox`, {
            headers: { cookie },
          }),
        )
        expect(response.status).toBe(200)
        const [row] = yield* Effect.tryPromise(() => response.json())
        const expected = DateTime.toDateUtc(
          DateTime.makeUnsafe(timestamp),
        ).toISOString()
        expect(row.firstAt).toBe(expected)
        expect(row.lastAt).toBe(expected)
      }),
    ),
  )
  it.live(
    "queries the authenticated directory and never returns other memberships",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const alice = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const bob = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[1]),
          )
          const charlie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[2]),
          )
          yield* server.db
            .update(characterProjection)
            .set({ name: "100%_Fox", species: "Arctic Fox", status: "active" })
            .where(eq(characterProjection.id, "fox"))

          const all = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/directory`, {
              headers: { cookie: alice },
            }),
          )
          expect(all.status).toBe(200)
          const rows = yield* Effect.tryPromise(() => all.json())
          expect(rows).toMatchObject({
            _tag: "Snapshot",
            userId: "alice",
            rows: [
              { id: "fox", role: "owner" },
              { id: "wolf", role: "owner" },
            ],
          })
          expect(rows.rows).toHaveLength(2)

          const bobSnapshot = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/directory`, { headers: { cookie: bob } }),
          )
          expect(
            yield* Effect.tryPromise(() => bobSnapshot.json()),
          ).toMatchObject({
            _tag: "Snapshot",
            userId: "bob",
            rows: [
              { id: "fox", role: "editor" },
              { id: "wolf", role: "editor" },
            ],
          })

          const literalSearch = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/directory?search=%25_`, {
              headers: { cookie: alice },
            }),
          )
          expect(
            yield* Effect.tryPromise(() => literalSearch.json()),
          ).toMatchObject({
            _tag: "Query",
            userId: "alice",
            rows: [{ id: "fox" }],
          })
          const emptySearch = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/directory?search=`, {
              headers: { cookie: alice },
            }),
          )
          expect(
            yield* Effect.tryPromise(() => emptySearch.json()),
          ).toMatchObject({
            _tag: "Query",
            userId: "alice",
          })
          const filtered = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/directory?status=active&sort=species`, {
              headers: { cookie: alice },
            }),
          )
          expect(yield* Effect.tryPromise(() => filtered.json())).toMatchObject(
            {
              _tag: "Query",
              userId: "alice",
              rows: [{ id: "fox", species: "Arctic Fox", status: "active" }],
            },
          )

          const viewerRows = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/directory`, {
              headers: { cookie: charlie },
            }),
          )
          expect(
            yield* Effect.tryPromise(() => viewerRows.json()),
          ).toMatchObject({
            _tag: "Snapshot",
            userId: "charlie",
            rows: [
              { id: "fox", role: "viewer" },
              { id: "wolf", role: "viewer" },
            ],
          })
          yield* server.db
            .delete(characterAccess)
            .where(
              and(
                eq(characterAccess.characterId, "fox"),
                eq(characterAccess.userId, "charlie"),
              ),
            )
          const afterRemoval = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/directory`, {
              headers: { cookie: charlie },
            }),
          )
          expect(
            yield* Effect.tryPromise(() => afterRemoval.json()),
          ).toMatchObject({
            _tag: "Snapshot",
            userId: "charlie",
            rows: [{ id: "wolf", role: "viewer" }],
          })
          const invalid = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/directory?status=bogus`, {
              headers: { cookie: alice },
            }),
          )
          expect(invalid.status).toBe(400)
          expect(
            yield* Effect.tryPromise(() =>
              fetch(`${server.baseURL}/directory`),
            ).pipe(Effect.map((response) => response.status)),
          ).toBe(401)
        }),
      ),
  )
})
