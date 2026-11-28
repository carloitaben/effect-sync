import * as Effect from "effect/Effect"

/** Plain JSON calls to the dev sync server. Cookies are included (the dev login cookie). */
export const request = (
  url: string,
  init?: { method: "POST"; body: unknown },
) =>
  Effect.gen(function* () {
    const response = yield* Effect.tryPromise(() =>
      fetch(url, {
        method: init?.method ?? "GET",
        credentials: "include",
        ...(init
          ? {
              headers: { "content-type": "application/json" },
              body: JSON.stringify(init.body),
            }
          : {}),
      }),
    )
    if (!response.ok)
      return yield* Effect.fail(
        new Error(`${init?.method ?? "GET"} ${url}: HTTP ${response.status}`),
      )
    return (yield* Effect.tryPromise(() => response.json())) as unknown
  })

export const devLogin = (serverUrl: string, userId: string) =>
  request(`${serverUrl}/dev/login`, { method: "POST", body: { userId } })
