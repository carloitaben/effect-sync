import { NodeRuntime } from "@effect/platform-node"
import * as Config from "effect/Config"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import { SqliteFile } from "./db/SqliteFile.ts"
import * as Server from "./Server.ts"

const filename = Effect.runSync(SqliteFile)
const port = Effect.runSync(Config.Int("PORT").pipe(Config.withDefault(3001)))

Layer.launch(Server.layer({ filename, port })).pipe(NodeRuntime.runMain)
