import { createServer as createTcpServer } from "node:net"
import { describe, expect, it } from "@effect/vitest"
import * as Cause from "effect/Cause"
import * as Context from "effect/Context"
import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as Fiber from "effect/Fiber"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Scope from "effect/Scope"
import { HttpFailure } from "../src/auth/Client.ts"
import * as Client from "../src/auth/Client.ts"
import { demoAccounts } from "../src/auth/demoAccounts.ts"
import * as Server from "../src/server/Server.ts"
import { prepareDatabase, tempDbFile, testAuthConfig } from "./harness.ts"

class TestTransportError extends Data.TaggedError("TestTransportError")<{
  readonly cause: unknown
}> {}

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
  catch: (cause) => new TestTransportError({ cause }),
})

const withHttpServer = <A, E>(
  use: (baseURL: string) => Effect.Effect<A, E, Scope.Scope>,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const filename = tempDbFile()
      yield* prepareDatabase(filename)
      const port = yield* availablePort
      const baseURL = `http://localhost:${port}`
      const scope = yield* Scope.make()
      yield* Layer.buildWithScope(
        Server.layer({ filename, port, auth: { ...testAuthConfig, baseURL } }),
        scope,
      )
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      return yield* use(baseURL)
    }),
  )

describe("Better Auth SDK client", () => {
  it.live(
    "signs in, returns parsed session dates, maps bad credentials, and signs out",
    () =>
      withHttpServer((baseURL) =>
        Effect.gen(function* () {
          const nativeFetch = globalThis.fetch
          let cookies = ""
          let abortRequests = false
          let onAbortRequest: ((signal: AbortSignal | null) => void) | undefined
          const credentials: Array<RequestCredentials | undefined> = []
          const pendingFetch = (
            signal: AbortSignal | null | undefined,
            notify: ((signal: AbortSignal | null) => void) | undefined,
          ) =>
            new Promise<Response>((_resolve, reject) => {
              notify?.(signal ?? null)
              if (signal === undefined || signal === null) {
                reject(
                  new Error("SDK request did not forward its abort signal"),
                )
                return
              }
              signal.addEventListener("abort", () => reject(signal.reason), {
                once: true,
              })
            })
          globalThis.fetch = async (input, init) => {
            credentials.push(init?.credentials)
            if (abortRequests) {
              return pendingFetch(init?.signal, onAbortRequest)
            }
            const headers = new Headers(init?.headers)
            if (cookies.length > 0) headers.set("cookie", cookies)
            const response = await nativeFetch(input, { ...init, headers })
            const setCookies = response.headers.getSetCookie()
            if (setCookies.length > 0) {
              cookies = setCookies
                .map((cookie) => cookie.split(";", 1)[0])
                .join("; ")
            }
            return response
          }
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => {
              globalThis.fetch = nativeFetch
            }),
          )
          const context = yield* Layer.build(Client.layer)
          const client = Context.get(context, Client.Client)
          expect(credentials).toHaveLength(0)
          const assertAborted = <A>(
            effect: Effect.Effect<A, Client.HttpFailure | Client.DecodeFailure>,
          ) =>
            Effect.gen(function* () {
              let resolveStarted!: (signal: AbortSignal | null) => void
              const started = new Promise<AbortSignal | null>(
                (resolve) => (resolveStarted = resolve),
              )
              abortRequests = true
              onAbortRequest = resolveStarted
              const requestCount = credentials.length
              const fiber = yield* effect.pipe(Effect.forkChild)
              const signal = yield* Effect.tryPromise({
                try: () => started,
                catch: (cause) => new TestTransportError({ cause }),
              })
              expect(signal).toBeInstanceOf(AbortSignal)
              yield* Fiber.interrupt(fiber)
              expect(signal?.aborted).toBe(true)
              expect(credentials).toHaveLength(requestCount + 1)
            }).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  abortRequests = false
                  onAbortRequest = undefined
                }),
              ),
            )

          const wrongPassword = yield* Effect.exit(
            client.signIn(baseURL, demoAccounts[0].email, "incorrect-password"),
          )
          expect(Exit.isFailure(wrongPassword)).toBe(true)
          if (Exit.isFailure(wrongPassword)) {
            const failure = Option.getOrThrow(
              Cause.findErrorOption(wrongPassword.cause),
            )
            expect(failure).toBeInstanceOf(HttpFailure)
            expect(failure).toMatchObject({ status: 401 })
          }

          const unavailable = yield* Effect.exit(
            client.session("http://127.0.0.1:1"),
          )
          expect(Exit.isFailure(unavailable)).toBe(true)
          if (Exit.isFailure(unavailable)) {
            expect(
              Option.getOrThrow(Cause.findErrorOption(unavailable.cause)),
            ).toMatchObject({ status: 0 })
          }

          const signedIn = yield* client.signIn(
            baseURL,
            demoAccounts[0].email,
            demoAccounts[0].password,
          )
          expect(signedIn.user.id).toBe(demoAccounts[0].id)
          expect(signedIn.sessionId).toEqual(expect.any(String))

          const session = yield* client.session(baseURL)
          expect(session?.sessionId).toBe(signedIn.sessionId)
          expect(session?.user.createdAt).toBeInstanceOf(Date)
          expect(credentials.every((value) => value === "include")).toBe(true)

          yield* assertAborted(client.session(baseURL))
          yield* assertAborted(
            client.signIn(
              baseURL,
              demoAccounts[0].email,
              demoAccounts[0].password,
            ),
          )
          yield* assertAborted(client.signOut(baseURL))

          yield* client.signOut(baseURL)
          const signedOutSession = yield* client.session(baseURL)
          expect(signedOutSession).toBeNull()
        }),
      ),
  )
})
