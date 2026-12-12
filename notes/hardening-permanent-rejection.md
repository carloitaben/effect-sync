# Permanent server rejection of durable local history

## Scope

This characterizes server-side rejection of an upload that already exists in the client's durable event journal. It is distinct from a local handler rejection: `test/browser-replica-persistent.test.ts` demonstrates that a locally rejected mutation is never journaled and a later write can commit. That is not evidence that a server-rejected durable event can be skipped.

## Upload path and observed invariant

`src/replication/Replica.ts:336-342` forwards each successful local write to the native EventLog client. The Effect 4.1.5 implementation at `~/.opensrc/repos/github.com/Effect-TS/effect/4.1.5/packages/effect/src/eventlog/EventLog.ts:1505-1522` sends unacknowledged journal entries with `remote.write`, records remote acknowledgements only when received, and retries failed writes on `remoteRetrySchedule`. The `withRemoteUncommited` batch remains the journal source until acknowledgements are persisted.

The transport converts server authorization errors into protocol errors: Effect source `EventLogServerUnencrypted.ts:216-229`; app-side `src/server/SyncAuthorization.ts:138-160` emits `EventLogServerAuthError` for a denied batch. `EventLogRemote.ts:368-377` retries Forbidden while resetting authentication (up to five attempts); the outer EventLog write retry at `EventLog.ts:1518-1521` then retries failures. There is no branch that marks the denied prefix as acknowledged, removes it, or allows subsequent entries to pass it. Consequently a permanently denied entry remains pending, and later journal entries in that upload are blocked behind it. The retry strategy may back off, but there is no resolution mechanism in this path.

The repository already has the required native harness: `test/harness.ts` starts the real authorization + SQL server, uses `RpcTest` clients and `EventLogRemote.makeUnencrypted`, and opens actual native replicas. The earlier claim that no harness was found was incorrect. A test-only wrapper around the native `EventLogRemote.write` can observe the real authorization failure without faking a denial or adding a production hook.

The relevant distinction is permanent rejection only while access remains denied: if editor permission is restored, the native retry path can upload and converge. This does not imply a policy for deleted resources (`NotFound`) or a user-facing export/discard recovery flow. No export/discard policy is implemented; do not silently prune rejected history, especially causally dependent Yjs entries.

## Server policy distinctions

- `src/replication/server/ResourcePolicy.ts:43-70` gates writes through resource existence, event validation, then resource authorization.
- `src/server/SyncAuthorization.ts:126-160` independently authorizes reads and writes. Write denials are persisted to `syncRejections` and logged; this is server-side visibility, not a client-facing resolution UI.
- `src/server/SyncAuthorization.ts:166-191` maps nonexistent stores to `EventLogServerStoreError(NotFound)`.
- `src/app/AppServer.ts:58-69, 87-99` binds account-owned resources to user identity. `src/character/CharacterServer.ts` supplies character-specific access.
- Resource revocation can thus produce persistent write denial while resource deletion can produce store-not-found. Neither policy changes the local journal.
- Account switching binds journals and identity storage to the user/resource in `src/replication/BrowserReplica.ts:57-69` and `659-685`; switching accounts does not itself discard the previous account's journal.

An offline client cannot know that access was revoked while disconnected. That does not change the separate local-data guarantee: its durable work remains on device, even though server acceptance is no longer assured.

## Missing guarantee and decision points

There is no settled archive/export/discard flow for permanently rejected durable history. Do not silently delete journal entries, reset the identity, or replace checkpoints: those could destroy recoverable user work or break causal dependencies. Yjs update ancestry is especially unsuitable for treating individual parent/delta entries as independently pruneable.

The minimal options need a product decision before implementation:

1. Keep retrying and expose a persistent blocked/error state, with local work retained.
2. Offer explicit export/backup, then explicit discard scoped to the affected resource (not identity-wide), with a clear warning that rejected work will not sync.
3. Offer a resource-level fork/duplicate workflow to preserve the local history as a new authorized resource.

Each needs an explicit rule for entries causally dependent on the rejected prefix and for the Yjs document stream. No recovery production implementation is proposed here.

## Test result

`test/permanent-upload-rejection.test.ts` passes against the real SQL authorization path. Bob's offline scalar remains locally visible and pending after viewer-role upload rejection, the server projection remains unchanged, and reopening the same memory-backed device retains the local scalar. The test observes the actual uploader by decorating `EventLog.Registry.registerRemote`; the journal is memory-backed and survives replica close/reopen only within the test device, not physical disk.
