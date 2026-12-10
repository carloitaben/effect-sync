# Persistent projection property suite

`test/persistent-projection-history.test.ts` runs 30 reproducible fast-check histories, each containing 1–24 accepted remote writes over three keys. It compares durable materialized rows against a fresh replay through native `EventRow.handler` and the established simple `conflictsFor` reference. Fixed seed: `20261210`; fast-check prints the seed/path/counterexample on failure. Change the `seed` option locally to explore other deterministic histories.

Covered invariants: set/patch/remove semantics (including absent-row patch/remove), logical conflicting writes to the same keys, late-arriving older entry IDs, incrementally applied journals, deferred explicit apply after accepted writes, repeated `apply`, generated explicit rebuilds, and persisted rows/progress after closing and reopening the same database. Deferred apply models a missed hint, not an actual `BroadcastChannel` fault. Cost is bounded by 30 isolated fake-IndexedDB databases and at most 24 materializations per run.

Not generated here: local/offline upload lifecycle, injected prepare failure, physical compaction, or network rejection. These retain focused deterministic tests; this property specifically exercises randomized journal/materializer parity. Resource/account isolation and shared-database multi-instance behavior also remain covered by existing tests, not generated in this suite.

`test/journal-conflict-index.test.ts` uses fixture-only deterministic native entry-ID bytes through `EventJournal.EntryId.make`; row index and explicit entropy determine byte ordering, so its fixed fast-check seed reproduces the same IDs and outputs, including equal-millisecond cases. These bytes test opaque ordering only and are not a UUID serialization or generation implementation.
