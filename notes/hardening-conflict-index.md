# Snapshot-local conflict indexing

## Semantics and implementation

`src/replication/JournalReplay.ts` builds nested `Map<event, Map<primaryKey, entries>>` buckets for one snapshot. Bucket append order matches source order. Every candidate is still checked with `EventJournal.Entry.Order(candidate, entry) > 0`, so duplicates are retained, equal IDs are excluded, and the native order remains authoritative. No persistent state or ID parsing is introduced. Replay refresh and materializer preparation use the original full scan for exactly one conflict lookup and one snapshot-local index for multiple lookups. Cold replay bases this decision on compacted outputs that actually request conflicts, while retaining the full initial selected snapshot as the conflict source. Empty work builds no index; the cold path remains lazy when there are no compactors.

This is query-count specialization, not a history-size threshold or alternate conflict resolver. A normal native client mutation appends one event, making the direct-scan path relevant to ordinary writes. It does not bound journal reads: full snapshot reads remain O(N).

## Reproducible microbenchmark

Run `RUN_CONFLICT_BENCH=1 pnpm exec vitest run test/journal-conflict-index.bench.test.ts --reporter=verbose`. The test emits structured JSON and compares equivalent conflict arrays via checksums, with two warmups and seven repeats. The former checked-in measurements below are RETRACTED: the old loop did not consume output, candidate counts were estimates, the purported hot dataset had eight event buckets, and many unique queries missed. Do not cite that run.

Valid replacement measurements and the separate opt-in native-query-builder fake-IDB benchmark are in `notes/hardening-materializer-benchmarks.md`. They are synthetic/local evidence, not browser measurements or performance guarantees.
