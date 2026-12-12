# Projection tracing hardening

Materializer apply and rebuild operations emit native Effect spans named `projection.apply` and `projection.rebuild`. Spans include the static operation and numeric schema version; on success they also include applied entry count, changed row count, rebuilt state, and durable revision.

The spans rely on native span duration; no custom timer, metric registry, per-entry instrumentation, or persistent diagnostics were added. Attributes deliberately exclude store/account/namespace identifiers, event or row content, and raw causes. Instrumentation does not alter failure channels or recovery behavior. Existing runtime failure logging is outside this change.
