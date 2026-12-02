import { createServer } from "node:http"
import { NodeHttpServer } from "@effect/platform-node"
import * as Effect from "effect/Effect"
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
import {
  makeApplicationReplicaServerForDatabase,
  type ApplicationServerServices,
} from "./ApplicationReplicaServer.ts"
import * as Database from "./db/Database.ts"
import { corsLayer, HttpRoutes, SYNC_PATH } from "./Http.ts"
import { ServerHandlers } from "./ServerHandlers.ts"
import * as SessionRpc from "./SessionRpc.ts"
import {
  makeStoreMappingLayer,
  makeSyncAuthorizationLayer,
} from "./SyncAuthorization.ts"

/** Accepted events live in `effect_events*` tables, next to the Drizzle tables, in one SQLite file. */
export const EventLogStorage = SqlEventLogServerUnencrypted.layerStorage()

/** Final startup boundary; the dependency output must satisfy every root requirement. */
export const provideImplementations = <A, E, R, IE, IR>(
  serverLayer: Layer.Layer<A, E, R>,
  implementationLayer: Layer.Layer<R, IE, IR>,
) => Layer.provide(serverLayer, implementationLayer)

export const layer = <E, R>(
  options: {
    readonly filename: string
    readonly port: number
    readonly auth: Auth.AuthConfig
  },
  implementationLayers: Layer.Layer<ApplicationServerServices, E, R>,
) => {
  const shared = Auth.layer(options.auth).pipe(
    Layer.provideMerge(Database.layerFile(options.filename)),
  )
  const implementations = implementationLayers.pipe(Layer.provideMerge(shared))
  const sessionRpc = SessionRpc.layer.pipe(Layer.provideMerge(shared))
  const replicaServer = Effect.map(
    Database.Database,
    makeApplicationReplicaServerForDatabase,
  )
  const eventLogHandlers = EventLogServerUnencrypted.layerNoRpcServer(
    ApplicationLog,
    ServerHandlers,
  ).pipe(
    Layer.provide([
      EventLogStorage,
      makeSyncAuthorizationLayer(replicaServer),
      makeStoreMappingLayer(replicaServer),
    ]),
  )
  const eventLogRpc = RpcServer.layerHttp({
    group: authenticatedEventLogRpcs,
    path: SYNC_PATH,
  }).pipe(
    Layer.provideMerge(eventLogHandlers),
    Layer.provide(RpcSerialization.layerSchemaBinary()),
  )
  const serverLayer = HttpRouter.serve(
    Layer.mergeAll(
      eventLogRpc,
      HttpRoutes,
      corsLayer(options.auth.trustedOrigins),
    ),
  ).pipe(
    Layer.provide(NodeHttpServer.layer(createServer, { port: options.port })),
    Layer.provideMerge(sessionRpc),
    Layer.provideMerge(shared),
  )
  return provideImplementations(serverLayer, implementations)
}
