import { createServer as createTcpServer } from "node:net"
import * as Context from "effect/Context"
import * as DateTime from "effect/DateTime"
import * as Effect from "effect/Effect"
import * as Exit from "effect/Exit"
import * as FetchHttpClient from "effect/http/FetchHttpClient"
import * as HttpClient from "effect/http/HttpClient"
import * as HttpClientRequest from "effect/http/HttpClientRequest"
import * as HttpClientResponse from "effect/http/HttpClientResponse"
import type { HttpMethod } from "effect/http/HttpMethod"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Schema from "effect/Schema"
import * as Scope from "effect/Scope"
import * as Auth from "../src/auth/Auth.ts"
import * as Database from "../src/server/db/Database.ts"
import * as Server from "../src/server/Server.ts"
import { prepareDatabase, tempDbFile, testAuthConfig } from "./harness.ts"

class PortReservationError extends Schema.TaggedError<
  PortReservationError,
  { readonly brand: unique symbol }
>()("PortReservationError", {
  cause: Schema.Defect(),
}) {}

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
  catch: (cause) => new PortReservationError({ cause }),
})

/** Real server over HTTP; `auth` is read from the same context for revocation tests. */
const startHttpServer = Effect.gen(function* () {
  const filename = tempDbFile()
  yield* prepareDatabase(filename)
  const port = yield* availablePort
  const baseURL = `http://localhost:${port}`
  const scope = yield* Scope.make()
  const context = yield* Layer.buildWithScope(
    Server.layer({ filename, port, auth: { ...testAuthConfig, baseURL } }),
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

export const withHttpServer = <A, E>(
  use: (server: TestHttpServer) => Effect.Effect<A, E, Scope.Scope>,
) =>
  Effect.scoped(
    Effect.acquireRelease(startHttpServer, (server) => server.close).pipe(
      Effect.flatMap(use),
    ),
  )

export interface RequestOptions {
  readonly method?: HttpMethod
  readonly headers?: Readonly<Record<string, string | undefined>>
  readonly body?: Schema.Json
}

export const request = (url: string, options: RequestOptions = {}) =>
  Effect.gen(function* () {
    let httpRequest = HttpClientRequest.make(options.method ?? "GET")(url)
    if (options.headers !== undefined) {
      httpRequest = HttpClientRequest.setHeaders(httpRequest, options.headers)
    }
    if (options.body !== undefined) {
      httpRequest = yield* HttpClientRequest.bodyJson(httpRequest, options.body)
    }
    return yield* HttpClient.execute(httpRequest)
  }).pipe(Effect.provide(FetchHttpClient.layer))

export const isoAt = (millis: number) =>
  DateTime.toDateUtc(DateTime.makeUnsafe(millis)).toISOString()

export const setCookieHeaders = (
  response: HttpClientResponse.HttpClientResponse,
) =>
  Option.getOrThrow(HttpClientResponse.toWeb(response)).headers.getSetCookie()

export const cookieHeader = (response: HttpClientResponse.HttpClientResponse) =>
  setCookieHeaders(response)
    .map((cookie) => cookie.split(";", 1)[0])
    .join("; ")
