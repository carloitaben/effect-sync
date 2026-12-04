import { defineConfig } from "drizzle-kit"
import * as Effect from "effect/Effect"
import { SqliteFile } from "./src/server/db/SqliteFile.ts"

export default defineConfig({
  schema: "./src/server/db/schema.ts",
  out: "./drizzle",
  dialect: "sqlite",
  dbCredentials: {
    url: Effect.runSync(SqliteFile),
  },
  // EventLog creates and owns its own `effect_*` tables; keep drizzle-kit away from them.
  tablesFilter: ["!effect_*"],
})
