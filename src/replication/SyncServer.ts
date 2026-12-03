import { EventLogServerUnencrypted } from "effect/eventlog"
import type { HttpRouter } from "effect/http"
import * as Layer from "effect/Layer"
import { RpcServer } from "effect/rpc"
import { authenticatedEventLogRpcs } from "../auth/SessionRpc.ts"
import * as ServerStore from "./ServerStore.ts"

export const layer = <
  D extends ServerStore.DefinitionInput,
  AccessR,
  MutationR,
  ReadR,
  CE = never,
  CR = never,
>(
  options: ServerStore.Options<D, AccessR, MutationR, ReadR, CE, CR>,
) =>
  RpcServer.layer(authenticatedEventLogRpcs).pipe(
    Layer.provide(EventLogServerUnencrypted.layerRpcHandlers),
    Layer.provideMerge(ServerStore.layer(options)),
  )

export const layerProtocolWebSocket = (options: {
  readonly path: HttpRouter.PathInput
}) => RpcServer.layerProtocolWebsocket(options)
