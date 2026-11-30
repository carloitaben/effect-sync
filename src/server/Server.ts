import { createServer } from "node:http"
import { NodeHttpServer } from "@effect/platform-node"
import {
  EventLogServerUnencrypted,
  SqlEventLogServerUnencrypted,
} from "effect/eventlog"
import { HttpRouter } from "effect/http"
import * as Layer from "effect/Layer"
import { RpcSerialization, RpcServer } from "effect/rpc"
import * as Auth from "../auth/Auth.ts"
import { authenticatedEventLogRpcs } from "../auth/SessionRpc.ts"
import { ApplicationLog } from "../EventLog.ts"
import * as Database from "./db/Database.ts"
import { corsLayer, HttpRoutes, SYNC_PATH } from "./Http.ts"
import { ServerHandlers } from "./ServerHandlers.ts"
import * as SessionRpc from "./SessionRpc.ts"
import {
  StoreMappingLayer,
  SyncAuthorizationLayer,
} from "./SyncAuthorization.ts"

/** Accepted events live in `effect_events*` tables, next to the Drizzle tables, in one SQLite file. */
export const EventLogStorage = SqlEventLogServerUnencrypted.layerStorage()

/** EventLog sync over a binary WebSocket at /eventlog. */
const EventLogHandlers = EventLogServerUnencrypted.layerNoRpcServer(
  ApplicationLog,
  ServerHandlers,
).pipe(
  Layer.provide([EventLogStorage, SyncAuthorizationLayer, StoreMappingLayer]),
)

const EventLogRpc = RpcServer.layerHttp({
  group: authenticatedEventLogRpcs,
  path: SYNC_PATH,
}).pipe(
  Layer.provideMerge(EventLogHandlers),
  Layer.provide(RpcSerialization.layerSchemaBinary()),
)

export const layer = (options: {
  readonly filename: string
  readonly port: number
  readonly auth: Auth.AuthConfig
}) => {
  const shared = Auth.layer(options.auth).pipe(
    Layer.provideMerge(Database.layerFile(options.filename)),
  )
  const sessionRpc = SessionRpc.layer.pipe(Layer.provideMerge(shared))
  return HttpRouter.serve(
    Layer.mergeAll(
      EventLogRpc,
      HttpRoutes,
      corsLayer(options.auth.trustedOrigins),
    ),
  ).pipe(
    Layer.provide(NodeHttpServer.layer(createServer, { port: options.port })),
    Layer.provideMerge(sessionRpc),
    Layer.provideMerge(shared),
  )
}
