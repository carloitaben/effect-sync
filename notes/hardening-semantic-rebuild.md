# Semantic projection upgrades

## RED

Before the upgrade path, applying with an older persisted semantic version failed with `ProjectionRepairRequired`; explicit rebuild also decoded malformed orphan rows before clearing them. A schema version higher than the running domain could be overwritten by explicit rebuild.

## GREEN

Materializer apply now detects a lower persisted semantic version and rebuilds from the authoritative journal. Both apply and rebuild check that persisted version is not newer inside the commit transaction, alongside revision CAS. Explicit rebuild skips decoding derived orphan rows when meta is absent; ordinary apply/read still surfaces malformed rows. Rebuild changes only the bound namespace and atomically updates rows, progress, and meta.

## Checks and limits

The semantic retry test uses a Deferred-gated fiber, interrupts it while preparation is blocked, disposes the first owner/journal scopes, then creates fresh scopes on the same database addresses and retries. This verifies cancellation and reopen/retry separately from typed failure tests.

Focused materializer suites pass. Typecheck is blocked by unrelated `test/materializer.bench.test.ts` fixture errors (`BookmarkWrite` payload mismatch); this fixture was not changed. A native transaction failure injected after progress insertion but before meta was not practical without a production hook, and actual process termination during a native transaction remains unverified. Existing write-failure coverage verifies transaction rollback on a typed failure only. No separate rebuild marker or generation was added. Physical schema migration remains a separate requirement for structural changes.

## Version fence correction

Review found the earlier one-sided `>` check let an older materializer read newer persisted rows. Reads now require an exact semantic version; apply/rebuild only reject a newer persisted version, so apply may upgrade older data. An apply-triggered upgrade reuses its locked control snapshot and journal read when preparing the rebuild, with the existing revision CAS still fencing commit. Added `test/projection-version-fences.test.ts` for stale reads, empty-journal upgrade, downgrade rejection, and empty-state semantic replay. The existing same-version and explicit-rebuild malformed-orphan cases remain covered in the materializer suite.
