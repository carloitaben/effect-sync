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
  await new Promise<void>((resolve) => {
    navigator.serviceWorker.addEventListener(
      "message",
      function onMessage(event) {
        if (event.data?.type !== "precached") return
        navigator.serviceWorker.removeEventListener("message", onMessage)
        resolve()
      },
    )
    registration.active!.postMessage({ type: "precache", urls })
  })
  document.documentElement.dataset.offlineShell = "ready"
}
