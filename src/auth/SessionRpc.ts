import { EventLogMessage } from "effect/eventlog"
import * as RpcMiddleware from "effect/rpc/RpcMiddleware"
import * as Schema from "effect/Schema"

export class SessionRpcAuthUnavailable extends Schema.TaggedError<
  SessionRpcAuthUnavailable,
  { readonly brand: unique symbol }
>()("SessionRpcAuthUnavailable", {
  requestTag: Schema.String,
  message: Schema.String,
}) {}

const SessionRpcError = Schema.Union([
  EventLogMessage.EventLogProtocolError,
  SessionRpcAuthUnavailable,
])

/** Typed authorization errors shared by the native RPC server and its client group. */
export class SessionRpcMiddleware extends RpcMiddleware.Service<SessionRpcMiddleware>()(
  "effect-sync/SessionRpc/Middleware",
  {
    error: SessionRpcError,
  },
) {}

export const authenticatedEventLogRpcs =
  EventLogMessage.EventLogRemoteRpcs.middleware(SessionRpcMiddleware)
