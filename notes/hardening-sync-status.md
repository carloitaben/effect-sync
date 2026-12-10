# Sync status correctness hardening

## Confirmed invariant

`connected` is only a transport observation. `pending` is only the polled count of local journal entries not acknowledged by that remote. A value of `pending: 0` establishes no inbound catch-up boundary, so neither signal proves that the replica has received all remote changes.

The local implementation derives pending from `inspectPendingEntries` in `src/replication/SyncStatus.ts`; it does not observe an incoming sequence head. Its `lastSyncAt` was refreshed on every poll satisfying connected + zero pending, making the displayed “last sync” timestamp a poll time rather than evidence of synchronization.

## LiveStore source/test trace

The requested clone at `/private/var/folders/t5/tmtpscgs6xnbngttgk7gkkv00000gp/T/livestore-research` confirms the relevant distinction in implementation and tests, not only PR descriptions:

- PR #1659 is commit `be15cefd` (stacked/merged under `21d65a6`). `packages/@livestore/livestore/src/store/create-store.ts` drains admitted client-session pushes during bounded scope close. Its test is in `tests/package-common/src/client-session/ClientSessionSyncProcessor.test.ts` (search “scope close”/shutdown); this is an outbound drain guarantee.
- PR #1661 is commit `deee3ee4`. `packages/@livestore/common/src/leader-thread/LeaderPersistence.ts` returns receipts for successful local/upstream persistence; `LeaderSyncProcessor.ts` publishes observable state only after persistence succeeds. `tests/package-common/src/leader-thread/LeaderPersistence.test.ts` asserts the persisted receipt and atomicity when persistence fails. These receipts establish a durable leader transition, not that an arbitrary client has caught up with all incoming backend events.
- Incoming events arrive to the client-session processor as pull payloads (`PayloadUpstreamAdvance` / `PayloadUpstreamRebase`) and are reconciled locally. The source/tests do not expose an incoming catch-up watermark to the application status layer. No native signal was found to support a “fully synchronized” label.

## Red/green

- Red: `test/sync-status.test.ts` observed `labelOf(connected, pending: 0)` return `"synchronized"` instead of an honest pending-upload label.
- Red coverage was added to `test/pending-revision.test.ts` for an unchanged zero count not advancing upload progress and for absence of a false last-sync timestamp.
- Green implementation removes `lastSyncAt`, only advances `lastProgressAt` on a lower/first-known pending count, and labels zero pending as `connected, no pending uploads`. The panel explicitly says `incoming catch-up: unverified`; pending work is described as uploads, with existing stall detection retained.
- Existing E2E expectations formerly asserting `"synchronized"` now assert the connected/no-pending label.

## Remaining bounds

No transport acknowledgement or inbound catch-up watermark was added; complete inbound synchronization remains unverified. The one-second diagnostic refresh still reads the full journal (`O(N)` in journal history) separately from pending inspection; that optimization is intentionally deferred.
