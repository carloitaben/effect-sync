import { EventLogServerUnencrypted } from "effect/eventlog"
import type { EventLogMessage } from "effect/eventlog"
import type { HttpRouter } from "effect/http"
import * as Layer from "effect/Layer"
import { RpcServer } from "effect/rpc"
import type * as Rpc from "effect/rpc/Rpc"
import type * as RpcGroup from "effect/rpc/RpcGroup"
import * as ServerStore from "./ServerStore.ts"

/** The unencrypted event-log procedures a replica server can serve. */
type EventLogTags = RpcGroup.Rpcs<
  typeof EventLogMessage.EventLogRemoteRpcs
>["_tag"]

/**
 * Serve a replica server over the caller's RPC group. The group owns its
 * middleware, so authentication and transport stay with the application.
 */
export const layer = <
  Rpcs extends Rpc.Any & { readonly _tag: EventLogTags },
  D extends ServerStore.DefinitionInput,
  AccessR,
  MutationR,
  ReadR,
  CE = never,
  CR = never,
>(
  rpcs: RpcGroup.RpcGroup<Rpcs>,
  options: ServerStore.Options<D, AccessR, MutationR, ReadR, CE, CR>,
) =>
  RpcServer.layer(rpcs).pipe(
    Layer.provide(EventLogServerUnencrypted.layerRpcHandlers),
    Layer.provideMerge(ServerStore.layer(options)),
  )

export const layerProtocolWebSocket = (options: {
  readonly path: HttpRouter.PathInput
}) => RpcServer.layerProtocolWebsocket(options)
