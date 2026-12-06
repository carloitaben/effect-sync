import { tanstackStart } from "@tanstack/react-start/plugin/vite"
import viteReact from "@vitejs/plugin-react"
import { nitro } from "nitro/vite"
import { defineConfig } from "vite"

// The browser probe is a dynamic import outside the app's entry graph. Listing
// it here lets the dev server pre-bundle its dependencies during startup, so
// the first test import cannot trigger a late re-optimization and page reload.
// `optimizeDeps` only affects the dev server; production builds ignore it.
const probeDependencyEntries = [
  "e2e/effect-indexeddb-probe.ts",
  "e2e/bookmark-projection-probe.ts",
]

export default defineConfig({
  resolve: { tsconfigPaths: true },
  optimizeDeps: { entries: probeDependencyEntries },
  plugins: [
    nitro(),
    tanstackStart({ prerender: { enabled: true } }),
    viteReact(),
  ],
})
