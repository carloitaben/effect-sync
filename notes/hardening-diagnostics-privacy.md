# Diagnostics privacy hardening

`Mutation.ts` previously built patch summaries with `JSON.stringify(payload.fields)`. Those summaries flow into `SyncStatus.Diagnostics.recentEvents`, which is exposed to the DebugPanel, so scalar document field values could appear in operational diagnostics.

Patch summaries now contain only the operation tag (`patch`). Yjs update summaries continue to report the update byte length, not binary content. Mutation payloads and event bytes are unchanged.

This only covers mutation summaries. Arbitrary error `Cause.pretty` logging may still contain payload data; its sanitization has not been proven.
