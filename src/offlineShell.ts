/**
 * Production only: registers the shell service worker (public/sw.js), which owns the
 * cache. On the first visit the worker didn't see this page's requests, so we send it
 * the list. Marks <html data-offline-shell="ready"> once the shell works offline.
 */
export const enableOfflineShell = async () => {
  if (!import.meta.env.PROD || !("serviceWorker" in navigator)) return
  await navigator.serviceWorker.register("/sw.js")
  const registration = await navigator.serviceWorker.ready
  const urls = [
    "/",
    ...new Set(
      performance
        .getEntriesByType("resource")
        .map((entry) => entry.name)
        .filter((url) => new URL(url).origin === location.origin),
    ),
  ]
  const precached = Stream.fromEventListener<MessageEvent>(
    navigator.serviceWorker,
    "message",
    { capture: false, passive: false, bufferSize: 1 },
  ).pipe(
    Stream.filter((event) => event.data?.type === "precached"),
    Stream.take(1),
    Stream.runDrain,
  )
  const waiting = Effect.runPromise(precached)
  if (registration.active === null) {
    throw new Error("service worker has no active worker")
  }
  registration.active.postMessage({ type: "precache", urls })
  await waiting
  document.documentElement.dataset.offlineShell = "ready"
}
import * as Effect from "effect/Effect"
import * as Stream from "effect/Stream"
