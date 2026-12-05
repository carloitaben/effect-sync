import { describe, expect, it } from "@effect/vitest"
import { and, eq } from "drizzle-orm"
import * as DateTime from "effect/DateTime"
import * as Effect from "effect/Effect"
import * as HttpClientResponse from "effect/http/HttpClientResponse"
import * as Queue from "effect/Queue"
import * as Schema from "effect/Schema"
import * as Stream from "effect/Stream"
import * as Auth from "../src/auth/Auth.ts"
import { demoAccounts } from "../src/auth/demoAccounts.ts"
import {
  characterAccess,
  characterProjection,
  sessions,
  syncRejections,
} from "../src/server/db/schema.ts"
import {
  cookieHeader,
  isoAt,
  request,
  setCookieHeaders,
  withHttpServer,
} from "./authHttp.ts"

const signIn = (baseURL: string, account: (typeof demoAccounts)[number]) =>
  Effect.gen(function* () {
    const response = yield* request(
      `${baseURL}${Auth.AUTH_PATH}/sign-in/email`,
      {
        method: "POST",
        headers: {
          origin: "http://localhost:3000",
        },
        body: {
          email: account.email,
          password: account.password,
        },
      },
    )
    expect(response.status).toBe(200)
    const result =
      yield* HttpClientResponse.schemaBodyJson(SignInResponse)(response)
    expect(result.user).toMatchObject({
      id: account.id,
      email: account.email,
    })
    const setCookies = setCookieHeaders(response)
    expect(setCookies.join(";")).toContain("HttpOnly")
    expect(setCookies.join(";")).toContain("SameSite=Lax")
    const cookie = cookieHeader(response)
    expect(cookie).not.toBe("")
    return cookie
  })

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

const DirectoryResponse = Schema.Struct({
  _tag: Schema.String,
  userId: Schema.String,
  rows: Schema.Array(Schema.Unknown),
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
          const cookie = yield* signIn(server.baseURL, demoAccounts[0])
          const response = yield* request(
            `${server.baseURL}${Auth.AUTH_PATH}/get-session`,
            {
              headers: {
                origin: "http://localhost:3000",
                cookie,
              },
            },
          )
          expect(response.status).toBe(200)
          const sessionResult =
            yield* HttpClientResponse.schemaBodyJson(SessionResponse)(response)
          expect(sessionResult.user).toMatchObject({
            id: "alice",
            email: "alice@example.test",
          })
          const currentTime = yield* DateTime.now
          const currentMillis = DateTime.toEpochMillis(currentTime)
          const expiresAt = Date.parse(sessionResult.session.expiresAt)
          expect(expiresAt).toBeGreaterThan(
            currentMillis + 29 * 24 * 60 * 60 * 1000,
          )
          expect(expiresAt).toBeLessThan(
            currentMillis + 31 * 24 * 60 * 60 * 1000,
          )

          const nearExpiry = currentMillis + 28 * 24 * 60 * 60 * 1000
          yield* server.db
            .update(sessions)
            .set({
              updatedAt: isoAt(currentMillis - 2 * 24 * 60 * 60 * 1000),
              expiresAt: isoAt(nearExpiry),
            })
            .where(eq(sessions.id, sessionResult.session.id))
          const renewedResponse = yield* request(
            `${server.baseURL}${Auth.AUTH_PATH}/get-session`,
            {
              headers: {
                origin: "http://localhost:3000",
                cookie,
              },
            },
          )
          const renewed =
            yield* HttpClientResponse.schemaBodyJson(SessionResponse)(
              renewedResponse,
            )
          expect(Date.parse(renewed.session.expiresAt)).toBeGreaterThan(
            nearExpiry + 24 * 60 * 60 * 1000,
          )

          yield* server.db
            .update(sessions)
            .set({ expiresAt: isoAt(0) })
            .where(eq(sessions.id, sessionResult.session.id))
          const expired = yield* request(
            `${server.baseURL}${Auth.AUTH_PATH}/get-session`,
            {
              headers: {
                origin: "http://localhost:3000",
                cookie,
              },
            },
          )
          const expiredBody = yield* expired.json
          expect(expiredBody).toBeNull()
          const meAfterExpiry = yield* request(`${server.baseURL}/me`, {
            headers: { cookie },
          })
          expect(meAfterExpiry.status).toBe(401)

          const freshCookie = yield* signIn(server.baseURL, demoAccounts[0])
          const logout = yield* request(
            `${server.baseURL}${Auth.AUTH_PATH}/sign-out`,
            {
              method: "POST",
              headers: {
                origin: "http://localhost:3000",
                cookie: freshCookie,
              },
            },
          )
          expect(logout.status).toBe(200)
          const logoutBody = yield* HttpClientResponse.schemaBodyJson(
            Schema.Struct({ success: Schema.Boolean }),
          )(logout)
          expect(logoutBody).toEqual({ success: true })
          const revocation = yield* Queue.take(events)
          expect(revocation).toMatchObject({
            sessionId: expect.any(String),
            userId: "alice",
          })
          const meAfterLogout = yield* request(`${server.baseURL}/me`, {
            headers: { cookie: freshCookie },
          })
          expect(meAfterLogout.status).toBe(401)
        }),
      ),
  )

  it.live("blocks unauthenticated debug routes and disables signup", () =>
    withHttpServer((server) =>
      Effect.gen(function* () {
        const preflight = yield* request(`${server.baseURL}/me`, {
          method: "OPTIONS",
          headers: {
            origin: "http://localhost:3000",
            "access-control-request-method": "GET",
            "access-control-request-headers": "content-type",
          },
        })
        expect(preflight.headers["access-control-allow-origin"]).toBe(
          "http://localhost:3000",
        )
        expect(preflight.headers["access-control-allow-credentials"]).toBe(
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
          const response = yield* request(`${server.baseURL}${path}`, {
            method,
            headers: {
              origin:
                path === "/eventlog" ? "http://localhost:3000" : undefined,
            },
            ...(method === "POST" ? { body: {} } : {}),
          })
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
          const response = yield* request(
            `${server.baseURL}${Auth.AUTH_PATH}${path}`,
            {
              method: "POST",
              headers: {
                origin: "http://localhost:3000",
              },
              body: {},
            },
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
          const ownerCookie = yield* signIn(server.baseURL, demoAccounts[0])
          const editorCookie = yield* signIn(server.baseURL, demoAccounts[1])
          const viewerCookie = yield* signIn(server.baseURL, demoAccounts[2])

          for (const [cookie, role] of [
            [ownerCookie, "owner"],
            [editorCookie, "editor"],
            [viewerCookie, "viewer"],
          ] as const) {
            const me = yield* request(`${server.baseURL}/me`, {
              headers: { cookie },
            })
            expect(me.status).toBe(200)
            const body =
              yield* HttpClientResponse.schemaBodyJson(MeResponse)(me)
            expect(body.access).toContainEqual({ characterId: "fox", role })
          }

          const listedUsers = yield* request(`${server.baseURL}/users`, {
            headers: { cookie: ownerCookie },
          })
          expect(listedUsers.status).toBe(200)
          const listed = yield* HttpClientResponse.schemaBodyJson(
            Schema.Array(ListedUser),
          )(listedUsers)
          expect(listed).toHaveLength(3)
          for (const user of listed) {
            expect(Object.keys(user).sort()).toEqual(["email", "id", "name"])
          }

          for (const cookie of [editorCookie, viewerCookie]) {
            const listResponse = yield* request(`${server.baseURL}/users`, {
              headers: { cookie },
            })
            expect(listResponse.status).toBe(403)
            const permissionResponse = yield* request(
              `${server.baseURL}/dev/permissions`,
              {
                method: "POST",
                headers: {
                  cookie,
                  origin: "http://localhost:3000",
                },
                body: {
                  characterId: "fox",
                  userId: "charlie",
                  role: "editor",
                },
              },
            )
            expect(permissionResponse.status).toBe(403)
          }

          const changed = yield* request(`${server.baseURL}/dev/permissions`, {
            method: "POST",
            headers: {
              cookie: ownerCookie,
              origin: "http://localhost:3000",
            },
            body: {
              characterId: "fox",
              userId: "charlie",
              role: "editor",
            },
          })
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
        const cookie = yield* signIn(server.baseURL, demoAccounts[0])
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

        const response = yield* request(
          `${server.baseURL}/sync/rejections?storeId=character%3Afox`,
          {
            headers: { cookie },
          },
        )
        expect(response.status).toBe(200)
        const [row] = yield* HttpClientResponse.schemaBodyJson(
          Schema.Array(
            Schema.Struct({
              firstAt: Schema.String,
              lastAt: Schema.String,
            }),
          ),
        )(response)
        const expected = isoAt(timestamp)
        expect(row).toMatchObject({ firstAt: expected, lastAt: expected })
      }),
    ),
  )
  it.live(
    "queries the authenticated directory and never returns other memberships",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const alice = yield* signIn(server.baseURL, demoAccounts[0])
          const bob = yield* signIn(server.baseURL, demoAccounts[1])
          const charlie = yield* signIn(server.baseURL, demoAccounts[2])
          yield* server.db
            .update(characterProjection)
            .set({ name: "100%_Fox", species: "Arctic Fox", status: "active" })
            .where(eq(characterProjection.id, "fox"))

          const all = yield* request(`${server.baseURL}/directory`, {
            headers: { cookie: alice },
          })
          expect(all.status).toBe(200)
          const rows =
            yield* HttpClientResponse.schemaBodyJson(DirectoryResponse)(all)
          expect(rows).toMatchObject({
            _tag: "Snapshot",
            userId: "alice",
            rows: [
              { id: "fox", role: "owner" },
              { id: "wolf", role: "owner" },
            ],
          })
          expect(rows.rows).toHaveLength(2)

          const bobSnapshot = yield* request(`${server.baseURL}/directory`, {
            headers: { cookie: bob },
          })
          const bobDirectory =
            yield* HttpClientResponse.schemaBodyJson(DirectoryResponse)(
              bobSnapshot,
            )
          expect(bobDirectory).toMatchObject({
            _tag: "Snapshot",
            userId: "bob",
            rows: [
              { id: "fox", role: "editor" },
              { id: "wolf", role: "editor" },
            ],
          })

          const literalSearch = yield* request(
            `${server.baseURL}/directory?search=%25_`,
            {
              headers: { cookie: alice },
            },
          )
          const literalResults =
            yield* HttpClientResponse.schemaBodyJson(DirectoryResponse)(
              literalSearch,
            )
          expect(literalResults).toMatchObject({
            _tag: "Query",
            userId: "alice",
            rows: [{ id: "fox" }],
          })
          const emptySearch = yield* request(
            `${server.baseURL}/directory?search=`,
            {
              headers: { cookie: alice },
            },
          )
          const emptyResults =
            yield* HttpClientResponse.schemaBodyJson(DirectoryResponse)(
              emptySearch,
            )
          expect(emptyResults).toMatchObject({
            _tag: "Query",
            userId: "alice",
          })
          const filtered = yield* request(
            `${server.baseURL}/directory?status=active&sort=species`,
            {
              headers: { cookie: alice },
            },
          )
          const filteredResults =
            yield* HttpClientResponse.schemaBodyJson(DirectoryResponse)(
              filtered,
            )
          expect(filteredResults).toMatchObject({
            _tag: "Query",
            userId: "alice",
            rows: [{ id: "fox", species: "Arctic Fox", status: "active" }],
          })

          const viewerRows = yield* request(`${server.baseURL}/directory`, {
            headers: { cookie: charlie },
          })
          const viewerDirectory =
            yield* HttpClientResponse.schemaBodyJson(DirectoryResponse)(
              viewerRows,
            )
          expect(viewerDirectory).toMatchObject({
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
          const afterRemoval = yield* request(`${server.baseURL}/directory`, {
            headers: { cookie: charlie },
          })
          const remainingDirectory =
            yield* HttpClientResponse.schemaBodyJson(DirectoryResponse)(
              afterRemoval,
            )
          expect(remainingDirectory).toMatchObject({
            _tag: "Snapshot",
            userId: "charlie",
            rows: [{ id: "wolf", role: "viewer" }],
          })
          const invalid = yield* request(
            `${server.baseURL}/directory?status=bogus`,
            {
              headers: { cookie: alice },
            },
          )
          expect(invalid.status).toBe(400)
          const unauthenticated = yield* request(`${server.baseURL}/directory`)
          expect(unauthenticated.status).toBe(401)
        }),
      ),
  )
})
