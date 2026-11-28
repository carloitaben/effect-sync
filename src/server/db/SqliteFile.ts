import * as Config from "effect/Config"

export const SqliteFile = Config.String("SQLITE_FILE").pipe(
  Config.withDefault("data/server.db"),
)
