import { createServer } from "node:http"
import { NodeHttpServer } from "@effect/platform-node"
import {
  EventLogServerUnencrypted,
  SqlEventLogServerUnencrypted,
} from "effect/eventlog"
import { HttpRouter } from "effect/http"
import * as Layer from "effect/Layer"
import { RpcSerialization, RpcServer } from "effect/rpc"
import { ApplicationLog } from "../EventLog.ts"
import * as Database from "./db/Database.ts"
import { HttpRoutes, SYNC_PATH } from "./Http.ts"
import { ServerHandlers } from "./ServerHandlers.ts"
import {
  StoreMappingLayer,
  SyncAuthorizationLayer,
} from "./SyncAuthorization.ts"

/** Accepted events live in `effect_events*` tables, next to the Drizzle tables, in one SQLite file. */
export const EventLogStorage = SqlEventLogServerUnencrypted.layerStorage()

/** EventLog sync over a binary WebSocket at /eventlog. */
const EventLogRpc = EventLogServerUnencrypted.layer(
  ApplicationLog,
  ServerHandlers,
).pipe(
  Layer.provide([
    RpcServer.layerProtocolWebsocket({ path: SYNC_PATH }).pipe(
      Layer.provide(RpcSerialization.layerSchemaBinary()),
    ),
    EventLogStorage,
    SyncAuthorizationLayer,
    StoreMappingLayer,
  ]),
)

export const layer = (options: {
  readonly filename: string
  readonly port: number
}) =>
  HttpRouter.serve(Layer.mergeAll(EventLogRpc, HttpRoutes)).pipe(
    Layer.provide(NodeHttpServer.layer(createServer, { port: options.port })),
    Layer.provide(Database.layerFile(options.filename)),
  )
