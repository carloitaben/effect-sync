import { createServer as createTcpServer } from "node:net"
import { NodeSocket } from "@effect/platform-node"
import { describe, expect, it } from "@effect/vitest"
import { and, eq, sql } from "drizzle-orm"
import * as Context from "effect/Context"
import * as Duration from "effect/Duration"
import * as Effect from "effect/Effect"
import { Base64 } from "effect/encoding"
import {
  EventLog,
  EventLogEncryption,
  EventLogMessage,
  EventLogRemote,
  EventLogSessionAuth,
} from "effect/eventlog"
import * as Exit from "effect/Exit"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Queue from "effect/Queue"
import * as Result from "effect/Result"
import { RpcClient, RpcSerialization } from "effect/rpc"
import * as Scope from "effect/Scope"
import * as Auth from "../src/auth/Auth.ts"
import { demoAccounts } from "../src/auth/demoAccounts.ts"
import { SessionRpcAuthUnavailable } from "../src/auth/SessionRpc.ts"
import { authenticatedEventLogRpcs } from "../src/auth/SessionRpc.ts"
import { ApplicationReplicaImplementationLayer } from "../src/server/ApplicationReplicaServer.ts"
import * as Database from "../src/server/db/Database.ts"
import { characterAccess, sessions } from "../src/server/db/schema.ts"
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
  if (!response.ok) throw new Error(`sign-in failed: ${response.status}`)
  return cookieHeader(response)
}

const sessionId = (baseURL: string, cookie: string) =>
  Effect.tryPromise(async () => {
    const response = await fetch(`${baseURL}${Auth.AUTH_PATH}/get-session`, {
      headers: { cookie },
    })
    if (!response.ok) throw new Error(`get-session failed: ${response.status}`)
    const body = (await response.json()) as {
      session: { id: string }
    }
    return body.session.id
  })

const registerIdentity = (baseURL: string, cookie: string) =>
  Effect.gen(function* () {
    const identity = yield* EventLog.makeIdentity.pipe(
      Effect.provide(EventLogEncryption.layerSubtle),
    )
    const signingPublicKey =
      yield* EventLogSessionAuth.deriveSigningPublicKey(identity)
    const response = yield* Effect.tryPromise(() =>
      fetch(`${baseURL}/identities`, {
        method: "POST",
        headers: {
          cookie,
          origin: "http://localhost:3000",
          "content-type": "application/json",
        },
        body: JSON.stringify({
          publicKey: identity.publicKey,
          signingPublicKey: Base64.encode(signingPublicKey),
        }),
      }),
    )
    if (!response.ok) {
      return yield* Effect.fail(
        new Error(`identity registration failed: ${response.status}`),
      )
    }
    return identity
  })

const makeRpcConnection = (
  baseURL: string,
  cookie: string,
  origin: string | null = "http://localhost:3000",
) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const protocolContext = yield* Layer.buildWithScope(
      RpcClient.layerProtocolSocket().pipe(
        Layer.provide([
          NodeSocket.layerWebSocket(
            `${baseURL.replace(/^http/, "ws")}/eventlog`,
            {
              headers: {
                cookie,
                ...(origin === null ? {} : { origin }),
              },
            },
          ),
          RpcSerialization.layerSchemaBinary(),
        ]),
      ),
      scope,
    ).pipe(
      Effect.onExit((exit) =>
        Exit.isFailure(exit) ? Scope.close(scope, exit) : Effect.void,
      ),
    )
    const client = yield* RpcClient.make(authenticatedEventLogRpcs).pipe(
      Effect.provideService(
        RpcClient.Protocol,
        Context.get(protocolContext, RpcClient.Protocol),
      ),
      Scope.provide(scope),
    )
    return {
      client,
      close: Scope.close(scope, Exit.void),
    }
  })

const withRpcConnection = <A, E>(
  baseURL: string,
  cookie: string,
  use: (
    connection: Effect.Success<ReturnType<typeof makeRpcConnection>>,
  ) => Effect.Effect<A, E, Scope.Scope>,
) =>
  Effect.acquireRelease(
    makeRpcConnection(baseURL, cookie),
    (connection) => connection.close,
  ).pipe(Effect.flatMap(use))

const makeRemote = (baseURL: string, cookie: string) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make()
    const context = yield* Layer.buildWithScope(
      EventLogRemote.layerUnencrypted.pipe(
        Layer.provide(
          RpcClient.layerProtocolSocket().pipe(
            Layer.provide([
              NodeSocket.layerWebSocket(
                `${baseURL.replace(/^http/, "ws")}/eventlog`,
                {
                  headers: { cookie, origin: "http://localhost:3000" },
                },
              ),
              RpcSerialization.layerSchemaBinary(),
            ]),
          ),
        ),
        Layer.provide(EventLog.layerRegistry),
      ),
      scope,
    )
    return {
      remote: Context.get(context, EventLogRemote.EventLogRemote),
      close: Scope.close(scope, Exit.void),
    }
  })

const withRemote = <A, E>(
  baseURL: string,
  cookie: string,
  use: (
    remote: Effect.Success<ReturnType<typeof makeRemote>>,
  ) => Effect.Effect<A, E, Scope.Scope>,
) =>
  Effect.acquireRelease(
    makeRemote(baseURL, cookie),
    (remote) => remote.close,
  ).pipe(Effect.flatMap(use))

const waitForStreamFailure = <A, E>(
  queue: Queue.Dequeue<A, E>,
  timeout: Duration.Input = "5 seconds",
) =>
  Effect.gen(function* () {
    while (true) {
      const result = yield* Effect.result(Queue.take(queue))
      if (Result.isFailure(result)) return result.failure
    }
  }).pipe(Effect.timeoutOption(timeout))

describe("native WebSocket RPC authentication", () => {
  it.live(
    "requires an authenticated upgrade and rejects RPC cookie overrides",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const unauthenticated = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/eventlog`, {
              headers: { origin: "http://localhost:3000" },
            }),
          )
          expect(unauthenticated.status).toBe(401)
          const unauthenticatedSocket = yield* Effect.exit(
            Effect.flatMap(
              makeRpcConnection(server.baseURL, ""),
              (connection) =>
                Effect.ensuring(
                  connection.client["EventLog.Hello"](),
                  connection.close,
                ),
            ),
          )
          expect(Exit.isFailure(unauthenticatedSocket)).toBe(true)

          const cookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const attackerOrigin = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/eventlog`, {
              headers: {
                cookie,
                origin: "https://attacker.example",
              },
            }),
          )
          expect(attackerOrigin.status).toBe(403)
          for (const origin of ["https://attacker.example", null] as const) {
            const rejectedOrigin = yield* Effect.exit(
              Effect.flatMap(
                makeRpcConnection(server.baseURL, cookie, origin),
                (connection) =>
                  Effect.ensuring(
                    connection.client["EventLog.Hello"](),
                    connection.close,
                  ),
              ),
            )
            expect(Exit.isFailure(rejectedOrigin)).toBe(true)
          }
          const ambiguousCookie = yield* Effect.tryPromise(() =>
            fetch(`${server.baseURL}/me`, {
              headers: {
                cookie: `${cookie}; better-auth.session_token=attacker`,
              },
            }),
          )
          expect(ambiguousCookie.status).toBe(401)
          yield* withRpcConnection(server.baseURL, cookie, ({ client }) =>
            Effect.gen(function* () {
              const hello = yield* client["EventLog.Hello"]()
              expect(hello.remoteId).toBeTruthy()

              const overridden = yield* Effect.result(
                RpcClient.withHeaders(client["EventLog.Hello"](), {
                  cookie: "better-auth.session_token=attacker",
                }),
              )
              expect(Result.isFailure(overridden)).toBe(true)
              if (Result.isFailure(overridden)) {
                expect(overridden.failure).toMatchObject({
                  code: "Unauthorized",
                })
              }
            }),
          )
        }),
      ),
  )

  it.live(
    "returns a typed unavailable RPC error when session lookup fails",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const cookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          yield* withRpcConnection(server.baseURL, cookie, ({ client }) =>
            Effect.gen(function* () {
              expect((yield* client["EventLog.Hello"]()).remoteId).toBeTruthy()
              yield* server.db.run(sql`DROP TABLE "session"`)

              const lookupFailure = yield* Effect.result(
                client["EventLog.Hello"](),
              )
              expect(Result.isFailure(lookupFailure)).toBe(true)
              if (Result.isFailure(lookupFailure)) {
                expect(lookupFailure.failure).toBeInstanceOf(
                  SessionRpcAuthUnavailable,
                )
                expect(lookupFailure.failure).toMatchObject({
                  _tag: "SessionRpcAuthUnavailable",
                  requestTag: "EventLog.Hello",
                })
                expect(
                  "code" in lookupFailure.failure &&
                    lookupFailure.failure.code === "Unauthorized",
                ).toBe(false)
              }

              const changes = yield* client["EventLog.Changes"](
                {
                  publicKey: "unregistered",
                  storeId: EventLogMessage.StoreId.make("character:fox"),
                  startSequence: 0,
                },
                { asQueue: true },
              )
              const streamLookupFailure = yield* Effect.result(
                Queue.take(changes),
              )
              expect(Result.isFailure(streamLookupFailure)).toBe(true)
              if (Result.isFailure(streamLookupFailure)) {
                expect(streamLookupFailure.failure).toMatchObject({
                  _tag: "SessionRpcAuthUnavailable",
                  requestTag: "EventLog.Changes",
                })
              }
            }),
          )
        }),
      ),
  )

  it.live(
    "owner removal ends the member's Changes stream and can re-invite",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const aliceCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const bobCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[1]),
          )
          const bobIdentity = yield* registerIdentity(server.baseURL, bobCookie)

          yield* withRemote(server.baseURL, bobCookie, ({ remote }) =>
            Effect.gen(function* () {
              const changes = yield* remote.changes({
                identity: bobIdentity,
                storeId: EventLogMessage.StoreId.make("character:fox"),
                startSequence: 0,
              })
              yield* Effect.timeout(
                Effect.as(Queue.take(changes), undefined),
                "5 seconds",
              )

              const changed = yield* Effect.tryPromise(() =>
                fetch(`${server.baseURL}/dev/permissions`, {
                  method: "DELETE",
                  headers: {
                    cookie: aliceCookie,
                    origin: "http://localhost:3000",
                    "content-type": "application/json",
                  },
                  body: JSON.stringify({
                    characterId: "fox",
                    userId: "bob",
                  }),
                }),
              )
              expect(changed.status).toBe(200)

              const streamFailure = yield* waitForStreamFailure(changes)
              expect(Option.isSome(streamFailure)).toBe(true)

              const invited = yield* Effect.tryPromise(() =>
                fetch(`${server.baseURL}/dev/permissions`, {
                  method: "POST",
                  headers: {
                    cookie: aliceCookie,
                    origin: "http://localhost:3000",
                    "content-type": "application/json",
                  },
                  body: JSON.stringify({
                    characterId: "fox",
                    userId: "bob",
                    role: "editor",
                  }),
                }),
              )
              expect(invited.status).toBe(200)

              const nonOwnerRemoval = yield* Effect.tryPromise(() =>
                fetch(`${server.baseURL}/dev/permissions`, {
                  method: "DELETE",
                  headers: {
                    cookie: bobCookie,
                    origin: "http://localhost:3000",
                    "content-type": "application/json",
                  },
                  body: JSON.stringify({
                    characterId: "fox",
                    userId: "charlie",
                  }),
                }),
              )
              expect(nonOwnerRemoval.status).toBe(403)
            }),
          )
        }),
      ),
  )

  it.live(
    "protects every owner identity while owners manage ordinary members",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const aliceCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const bobCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[1]),
          )
          const requestPermission = (
            method: "POST" | "DELETE",
            cookie: string,
            userId: string,
            role?: "editor" | "owner" | "viewer",
          ) =>
            Effect.tryPromise(() =>
              fetch(`${server.baseURL}/dev/permissions`, {
                method,
                headers: {
                  cookie,
                  origin: "http://localhost:3000",
                  "content-type": "application/json",
                },
                body: JSON.stringify({
                  characterId: "fox",
                  userId,
                  ...(role === undefined ? {} : { role }),
                }),
              }),
            )

          const demoteOwner = yield* requestPermission(
            "POST",
            aliceCookie,
            "alice",
            "editor",
          )
          expect(demoteOwner.status).toBe(403)
          expect(yield* Effect.tryPromise(() => demoteOwner.json())).toEqual({
            error: "forbidden",
          })

          const removeOwner = yield* requestPermission(
            "DELETE",
            aliceCookie,
            "alice",
          )
          expect(removeOwner.status).toBe(403)
          expect(yield* Effect.tryPromise(() => removeOwner.json())).toEqual({
            error: "forbidden",
          })

          const promoteMember = yield* requestPermission(
            "POST",
            aliceCookie,
            "bob",
            "owner",
          )
          expect(promoteMember.status).toBe(400)

          for (const method of ["POST", "DELETE"] as const) {
            const memberManagement = yield* requestPermission(
              method,
              bobCookie,
              "charlie",
              method === "POST" ? "viewer" : undefined,
            )
            expect(memberManagement.status).toBe(403)
          }

          yield* server.db
            .update(characterAccess)
            .set({ role: "owner" })
            .where(
              and(
                eq(characterAccess.characterId, "fox"),
                eq(characterAccess.userId, "bob"),
              ),
            )
          const demoteAnotherOwner = yield* requestPermission(
            "POST",
            aliceCookie,
            "bob",
            "viewer",
          )
          expect(demoteAnotherOwner.status).toBe(403)
          const removeAnotherOwner = yield* requestPermission(
            "DELETE",
            aliceCookie,
            "bob",
          )
          expect(removeAnotherOwner.status).toBe(403)
          yield* server.db
            .update(characterAccess)
            .set({ role: "editor" })
            .where(
              and(
                eq(characterAccess.characterId, "fox"),
                eq(characterAccess.userId, "bob"),
              ),
            )

          const removedMember = yield* requestPermission(
            "DELETE",
            aliceCookie,
            "bob",
          )
          expect(removedMember.status).toBe(200)
          const invitedMember = yield* requestPermission(
            "POST",
            aliceCookie,
            "bob",
            "editor",
          )
          expect(invitedMember.status).toBe(200)

          const [ownerAccess] = yield* server.db
            .select({
              userId: characterAccess.userId,
              role: characterAccess.role,
            })
            .from(characterAccess)
            .where(
              and(
                eq(characterAccess.characterId, "fox"),
                eq(characterAccess.userId, "alice"),
              ),
            )
          expect(ownerAccess).toEqual({ userId: "alice", role: "owner" })
        }),
      ),
  )

  it.live(
    "revokes active streams on logout without affecting another browser or relogin",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const aliceCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const bobCookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[1]),
          )
          const aliceIdentity = yield* registerIdentity(
            server.baseURL,
            aliceCookie,
          )
          yield* withRpcConnection(server.baseURL, aliceCookie, (alice) =>
            withRpcConnection(server.baseURL, bobCookie, (bob) =>
              withRemote(server.baseURL, aliceCookie, ({ remote }) =>
                Effect.gen(function* () {
                  expect(
                    (yield* alice.client["EventLog.Hello"]()).remoteId,
                  ).toBeTruthy()
                  expect(
                    (yield* bob.client["EventLog.Hello"]()).remoteId,
                  ).toBeTruthy()

                  const crossAccountFailure = yield* withRemote(
                    server.baseURL,
                    bobCookie,
                    ({ remote: bobRemote }) =>
                      Effect.gen(function* () {
                        const queue = yield* bobRemote.changes({
                          identity: aliceIdentity,
                          storeId:
                            EventLogMessage.StoreId.make("character:fox"),
                          startSequence: 0,
                        })
                        return yield* waitForStreamFailure(queue)
                      }),
                  )
                  expect(Option.isSome(crossAccountFailure)).toBe(true)
                  if (Option.isSome(crossAccountFailure)) {
                    expect(crossAccountFailure.value).toMatchObject({
                      method: "authenticate",
                      cause: { code: "Unauthorized" },
                    })
                  }

                  const changes = yield* remote.changes({
                    identity: aliceIdentity,
                    storeId: EventLogMessage.StoreId.make("character:fox"),
                    startSequence: 0,
                  })
                  // The seeded history proves the native Changes RPC is running
                  // before logout; then the still-open stream must fail.
                  yield* Effect.timeout(
                    Effect.as(Queue.take(changes), undefined),
                    "5 seconds",
                  )

                  const ambiguousLogout = yield* Effect.tryPromise(() =>
                    fetch(`${server.baseURL}${Auth.AUTH_PATH}/sign-out`, {
                      method: "POST",
                      headers: {
                        origin: "http://localhost:3000",
                        cookie: `${aliceCookie}; better-auth.session_token=attacker`,
                      },
                    }),
                  )
                  expect(ambiguousLogout.status).toBe(400)
                  expect(
                    yield* Effect.tryPromise(() => ambiguousLogout.json()),
                  ).toEqual({ error: "ambiguous session cookie" })
                  const stillLoggedIn = yield* Effect.tryPromise(() =>
                    fetch(`${server.baseURL}/me`, {
                      headers: { cookie: aliceCookie },
                    }),
                  )
                  expect(stillLoggedIn.status).toBe(200)
                  expect(
                    Option.isNone(
                      yield* waitForStreamFailure(changes, "100 millis"),
                    ),
                  ).toBe(true)

                  const logout = yield* Effect.tryPromise(() =>
                    fetch(`${server.baseURL}${Auth.AUTH_PATH}/sign-out`, {
                      method: "POST",
                      headers: {
                        origin: "http://localhost:3000",
                        cookie: aliceCookie,
                      },
                    }),
                  )
                  expect(logout.status).toBe(200)

                  const streamFailure = yield* waitForStreamFailure(changes)
                  expect(Option.isSome(streamFailure)).toBe(true)

                  const staleConnection = yield* Effect.result(
                    alice.client["EventLog.Hello"](),
                  )
                  expect(Result.isFailure(staleConnection)).toBe(true)
                  const otherSession = yield* bob.client["EventLog.Hello"]()
                  expect(otherSession.remoteId).toBeTruthy()

                  const freshAliceSessionCookie = yield* Effect.tryPromise(() =>
                    signIn(server.baseURL, demoAccounts[0]),
                  )
                  const staleAfterRelogin = yield* Effect.result(
                    alice.client["EventLog.Hello"](),
                  )
                  expect(Result.isFailure(staleAfterRelogin)).toBe(true)
                  expect(freshAliceSessionCookie).not.toBe(aliceCookie)
                }),
              ),
            ),
          )
        }),
      ),
  )

  it.live("expires a session and terminates its active Changes stream", () =>
    withHttpServer((server) =>
      Effect.gen(function* () {
        const cookie = yield* Effect.tryPromise(() =>
          signIn(server.baseURL, demoAccounts[0]),
        )
        const identity = yield* registerIdentity(server.baseURL, cookie)
        const id = yield* sessionId(server.baseURL, cookie)
        const expiry = Date.now() + 750
        yield* server.db
          .update(sessions)
          .set({ expiresAt: new Date(expiry).toISOString() })
          .where(eq(sessions.id, id))

        yield* withRpcConnection(server.baseURL, cookie, ({ client }) =>
          withRemote(server.baseURL, cookie, ({ remote }) =>
            Effect.gen(function* () {
              expect((yield* client["EventLog.Hello"]()).remoteId).toBeTruthy()
              const changes = yield* remote.changes({
                identity,
                storeId: EventLogMessage.StoreId.make("character:fox"),
                startSequence: 0,
              })
              const failure = yield* waitForStreamFailure(changes)
              expect(Option.isSome(failure)).toBe(true)

              const expiredRpc = yield* Effect.result(
                client["EventLog.Hello"](),
              )
              expect(Result.isFailure(expiredRpc)).toBe(true)
              const expiredWrite = yield* Effect.result(
                client["EventLog.WriteSingle"]({
                  data: new Uint8Array(),
                }),
              )
              expect(Result.isFailure(expiredWrite)).toBe(true)
              if (Result.isFailure(expiredWrite)) {
                expect(expiredWrite.failure).toMatchObject({
                  code: "Unauthorized",
                })
              }
            }),
          ),
        )
      }),
    ),
  )

  it.live(
    "rechecks a refreshed DB expiry instead of ending the socket at its old deadline",
    () =>
      withHttpServer((server) =>
        Effect.gen(function* () {
          const cookie = yield* Effect.tryPromise(() =>
            signIn(server.baseURL, demoAccounts[0]),
          )
          const identity = yield* registerIdentity(server.baseURL, cookie)
          const id = yield* sessionId(server.baseURL, cookie)
          const now = Date.now()
          const oldExpiry = now + 750
          yield* server.db
            .update(sessions)
            .set({
              updatedAt: new Date(now - 2 * 24 * 60 * 60 * 1000).toISOString(),
              expiresAt: new Date(oldExpiry).toISOString(),
            })
            .where(eq(sessions.id, id))

          yield* withRemote(server.baseURL, cookie, ({ remote }) =>
            Effect.gen(function* () {
              const changes = yield* remote.changes({
                identity,
                storeId: EventLogMessage.StoreId.make("character:fox"),
                startSequence: 0,
              })
              yield* Effect.timeout(
                Effect.as(Queue.take(changes), undefined),
                "5 seconds",
              )

              const refreshed = yield* Effect.tryPromise(() =>
                fetch(`${server.baseURL}${Auth.AUTH_PATH}/get-session`, {
                  headers: { cookie },
                }),
              )
              expect(refreshed.status).toBe(200)
              const session = (yield* Effect.tryPromise(() =>
                refreshed.json(),
              )) as { readonly session: { readonly expiresAt: string } }
              expect(Date.parse(session.session.expiresAt)).toBeGreaterThan(
                oldExpiry + 24 * 60 * 60 * 1000,
              )

              const prematureFailure = yield* waitForStreamFailure(
                changes,
                "1 second",
              )
              expect(Option.isNone(prematureFailure)).toBe(true)

              const logout = yield* Effect.tryPromise(() =>
                fetch(`${server.baseURL}${Auth.AUTH_PATH}/sign-out`, {
                  method: "POST",
                  headers: {
                    origin: "http://localhost:3000",
                    cookie,
                  },
                }),
              )
              expect(logout.status).toBe(200)
              expect(Option.isSome(yield* waitForStreamFailure(changes))).toBe(
                true,
              )
            }),
          )
        }),
      ),
  )
})
