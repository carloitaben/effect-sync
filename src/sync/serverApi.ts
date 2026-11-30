import * as Data from "effect/Data"
import * as Effect from "effect/Effect"
import * as FetchHttpClient from "effect/http/FetchHttpClient"
import * as HttpClient from "effect/http/HttpClient"
import * as HttpClientRequest from "effect/http/HttpClientRequest"
import * as Layer from "effect/Layer"

export class ServerApiFailure extends Data.TaggedError("ServerApiFailure")<{
  readonly url: string
  readonly status: number
}> {}

const clientLayer = FetchHttpClient.layer.pipe(
  Layer.provide([
    Layer.succeed(FetchHttpClient.RequestInit, { credentials: "include" }),
  ]),
)

/** JSON calls to the sync server, with browser-managed HttpOnly session cookies. */
export const request = (
  url: string,
  init?: { method: "POST"; body: unknown },
) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient
    const base = init
      ? HttpClientRequest.bodyJsonUnsafe(init.body)(HttpClientRequest.post(url))
      : HttpClientRequest.get(url)
    const response = yield* client.execute(base).pipe(
      Effect.provideService(FetchHttpClient.RequestInit, {
        credentials: "include",
      }),
    )
    if (response.status < 200 || response.status >= 300) {
      return yield* new ServerApiFailure({ url, status: response.status })
    }
    return yield* response.json
  }).pipe(Effect.provide(clientLayer), Effect.withTracerEnabled(false))
export const devLogin = (serverUrl: string, userId: string) =>
  request(`${serverUrl}/dev/login`, { method: "POST", body: { userId } })
