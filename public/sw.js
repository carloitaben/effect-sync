// Minimal offline app shell. Only the shell (HTML + same-origin assets) is cached here;
// data lives in IndexedDB and is synced by EventLog. The sync server is cross-origin and
// never intercepted. Bump CACHE on incompatible changes; old caches are deleted.
const CACHE = "app-shell-v1"

self.addEventListener("install", () => self.skipWaiting())
self.addEventListener("activate", (event) =>
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(
          keys.filter((key) => key !== CACHE).map((key) => caches.delete(key)),
        ),
      )
      .then(() => self.clients.claim()),
  ),
)

const put = (request, response) => {
  if (response.ok) {
    return caches
      .open(CACHE)
      .then((cache) =>
        cache.put(
          request,
          request === "/" ? navigationResponse(response) : response,
        ),
      )
  }
}

// Cache Storage retains the final URL of a followed redirect. Returning that response
// for a navigation whose redirect mode is "manual" becomes a network error.
const navigationResponse = (response) => {
  if (!response.redirected) return response
  const headers = new Headers(response.headers)
  headers.delete("content-encoding")
  headers.delete("content-length")
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  })
}

// The page sends what it loaded before this worker controlled it (first visit only).
self.addEventListener("message", (event) => {
  if (event.data?.type !== "precache") return
  event.waitUntil(
    caches.open(CACHE).then(async (cache) => {
      for (const url of event.data.urls)
        if (!(await cache.match(url))) {
          if (url === "/") {
            const response = await fetch(url)
            await cache.put(url, navigationResponse(response))
          } else {
            await cache.add(url)
          }
        }
      event.source?.postMessage({ type: "precached" })
    }),
  )
})

self.addEventListener("fetch", (event) => {
  const request = event.request
  const url = new URL(request.url)
  if (request.method !== "GET" || url.origin !== self.location.origin) return

  if (request.mode === "navigate") {
    // Network first, so online users get the current app; the cached shell when offline.
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response.ok) event.waitUntil(put("/", response.clone()))
          return response
        })
        .catch(() =>
          caches
            .match("/")
            .then((cached) =>
              cached ? navigationResponse(cached) : Response.error(),
            ),
        ),
    )
    return
  }

  // Hashed build assets never change: cache first.
  event.respondWith(
    caches.match(request).then(
      (cached) =>
        cached ??
        fetch(request).then((response) => {
          if (response.ok) event.waitUntil(put(request, response.clone()))
          return response
        }),
    ),
  )
})
