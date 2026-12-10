# Yjs cold replay benchmark

This is an opt-in microbenchmark, not a production change or a claim about browser performance. Run with `RUN_YJS_REPLAY_BENCH=1 pnpm exec vitest run test/yjs-replay.bench.test.ts --reporter=verbose --testTimeout=120000`. It generates edits on two independent `Y.Doc`s, captures incremental updates, then compares sequential raw replay with `Y.mergeUpdates` followed by replay. A causal parent/child delta check applies the child first and verifies that the merge still resolves its dependency. Generation, merge, replay, and snapshot encoding are timed separately.

## Result

Observed on macOS 14.6 / Apple Silicon, Node v26.12.1, Vitest 5.1.1, pinned Yjs 13.6.33. Single run; times are milliseconds, sizes are bytes. `heapUsedBytes` is a process-wide point-in-time Node heap reading after each workload, not per-case allocation or peak RSS.

| Updates | Generation ms | Retained update bytes | Merged bytes | Merge ms | Raw replay ms | Merged replay ms | Final snapshot bytes | Snapshot encode ms | Process heap used |
| ------: | ------------: | --------------------: | -----------: | -------: | ------------: | ---------------: | -------------------: | -----------------: | ----------------: |
|     100 |          4.43 |                 2,798 |        1,030 |     3.37 |          2.54 |             0.71 |                  172 |               0.07 |        30,764,416 |
|   1,000 |         22.10 |                31,374 |       10,904 |    28.19 |          8.00 |             0.83 |                1,080 |               0.04 |        39,421,928 |
|  10,000 |        251.35 |               319,374 |      109,904 | 3,942.12 |         48.70 |             4.07 |               10,080 |               0.11 |        62,291,472 |

Structured output was retained outside the repository at `/private/var/folders/t5/tmtpscgs6xnbngttgk7gkkv00000gp/T/yjs-replay-bench-results.txt`. Results are workload- and machine-specific. At 10,000 updates merge cost dominates these timings, while replaying the merged update is much faster than applying every update individually. 100,000 was not run: a 3.9 second merge at 10,000 plus increasing generation/merge costs makes a 100,000 workload outside this bounded evaluation. No browser engine, IndexedDB, real journal codec/storage, or multi-user presence was measured; Node heap is not browser memory.

This evidence is enough to confirm the bounded optimization tradeoff, not enough to justify a persisted snapshot architecture. Cold replay compaction remains a transient replay view: it does not prune/update the durable event journal. Startup still reads the full journal before it can build that merged replay view, so merging does not remove the O(history) journal read or retained history.

A durable snapshot would need explicit correspondence to the exact source entries/version it represents, and invalidation/replacement handling when source events are missed (including missed notifications) or history is replaced. Without that contract, a stored snapshot can be stale while appearing complete. A second ledger or persistent snapshot table would be redundant and unsafe to invent from this measurement. Do not implement one based on these timings alone.

The existing bridge tests include an actual Effect scope interruption of a pending `Effect.never` write and verify interruption, pending durability state, and document destruction. This is orderly scope interruption only; it is not a process kill, crash, power loss, or browser tab termination test.

## Verification

- `RUN_YJS_REPLAY_BENCH=1 pnpm exec vitest run test/yjs-replay.bench.test.ts --reporter=verbose --testTimeout=120000` — passed; structured results retained at the temp path above.
- `pnpm exec vitest run test/bridge.test.ts test/character-cold-replay.test.ts test/character-compaction.test.ts --reporter=dot` — 18 tests passed, including bridge closure, raw-vs-cold replay invariants, and causal update ordering.
- Provenance: project dependency pins `yjs` to `13.6.33`; `opensrc path yjs` resolved source at `~/.opensrc/repos/github.com/yjs/yjs/13.6.33`. Benchmark uses project-installed public APIs; no dependency internals were required.

## Merge complexity investigation (incomplete)

Pinned source `src/utils/updates.js` shows `mergeUpdates` delegates to `mergeUpdatesV2` with the V1 decoder/encoder. For multiple updates, it constructs one lazy decoder per input, repeatedly filters and sorts active decoders by client/clock while selecting structs, then merges delete sets. This repeated ordering work makes input count material even when updates encode compact sequential changes. Intermediates are legitimate Yjs updates; however, this inspection alone does not establish that tree merging is faster or that its memory cost is acceptable.

A rerun of the existing cold replay benchmark on this machine measured all-at-once native merge at 1.34 ms / 15.82 ms / 1,235.11 ms for 100 / 1,000 / 10,000 updates (single run). This substantially differs from the earlier 3,942 ms 10k run and is not an all-at-once-versus-tree comparison. No balanced fanout comparison or production-compactor benchmark was completed, so there is no evidence here to justify a production change. CharacterDocumentCompaction remains unchanged.

## Balanced fanout comparison

The opt-in `test/yjs-merge-fanout.bench.test.ts` captures one deterministic update array per size and compares native all-at-once merge with balanced trees using fanouts 2, 16, and 64. Each strategy has one warmup and five timed samples; results are median/min/max milliseconds. Every output is applied to a fresh document and checked against the first strategy's text and encoded state vector. The causal child-before-parent delta check runs through each strategy. This measures native merge work only, not production replay integration.

Observed on macOS, Node v26.12.1 arm64, Vitest 5.1.1, Yjs 13.6.33. V8 heap limit reported as 4,395,630,592 bytes; this is a runtime heap limit, not measured peak RSS or per-case memory. Times in milliseconds:

| Updates | Strategy    |   Median |    Min |      Max | Merged bytes |
| ------: | :---------- | -------: | -----: | -------: | -----------: |
|     100 | all-at-once |     0.51 |   0.47 |     0.65 |        1,030 |
|     100 | fanout 2    |     0.99 |   0.86 |     1.89 |        1,030 |
|     100 | fanout 16   |     0.21 |   0.20 |     0.24 |        1,030 |
|     100 | fanout 64   |     0.21 |   0.21 |     0.23 |        1,030 |
|   1,000 | all-at-once |    13.98 |  13.90 |    14.42 |       10,904 |
|   1,000 | fanout 2    |     8.93 |   6.81 |     9.27 |       10,904 |
|   1,000 | fanout 16   |     1.86 |   1.64 |     1.99 |       10,904 |
|   1,000 | fanout 64   |     1.56 |   1.44 |     1.66 |       10,904 |
|  10,000 | all-at-once | 1,177.43 | 870.72 | 1,213.27 |      109,904 |
|  10,000 | fanout 2    |    83.54 |  82.09 |    85.09 |      109,904 |
|  10,000 | fanout 16   |    20.08 |  19.81 |    21.02 |      109,904 |
|  10,000 | fanout 64   |    17.89 |  17.42 |    18.08 |      109,904 |

Structured output: `/private/var/folders/t5/tmtpscgs6xnbngttgk7gkkv00000gp/T/yjs-merge-fanout-results.txt`. The 10k case shows a large improvement for tree merging, especially fanouts 16/64, but this is a single machine/workload benchmark and not evidence for changing the production compactor without an integration benchmark. 100,000 updates were intentionally not run; peak RSS and browser memory were not measured.

- `RUN_YJS_MERGE_FANOUT_BENCH=1 pnpm exec vitest run test/yjs-merge-fanout.bench.test.ts --reporter=verbose --testTimeout=120000` — passed; output retained at the temp path above.

## Production backlog compactor fanout

The character backlog compactor now merges native Yjs updates in batches of at most 64, repeating until one update remains. This retains the existing replacement-event behavior and failure fallback: if any batch fails, every original entry is forwarded; no partial merge output is written. Fanout 64 is the measured low-depth choice and requires no update codec or schema change.

Focused registry tests cover 4,099 incremental/duplicate updates, state-vector and decoded-document equivalence, and an invalid update in a later batch forwarding the complete history. The tests also continue to check compactor-produced replacement entries are synthetic rather than original journal IDs. This transient backlog replacement does not prune stored history or reduce raw retained bytes.

The opt-in production-registry comparison is `test/yjs-production-compactor.bench.test.ts`, run with `RUN_YJS_PRODUCTION_COMPACTOR_BENCH=1 pnpm exec vitest run test/yjs-production-compactor.bench.test.ts --reporter=verbose --testTimeout=120000`. It registers both the current production compactor and a minimal test-local original single-merge compactor against `UpdateCharacterDocument.eventGroup`, creates one shared set of encoded journal entries per size, then times the actual registry effect through decode, merge, write/encode, and output decode/replay. One warmup and three timed samples; the result includes median/min/max. Inputs are unchanged and reused for each invocation, with byte totals below; each strategy emits one replacement with the same encoded payload size and matching text/state vector.

Observed on macOS, Node v26.12.1 arm64, Vitest 5.1.1, Yjs 13.6.33:

| Updates | Raw input payload bytes | Original single-merge median (range) ms | Production fanout-64 median (range) ms | Output payload bytes |
| ------: | ----------------------: | --------------------------------------: | -------------------------------------: | -------------------: |
|     100 |                   6,028 |                        1.84 (1.31–2.20) |                       0.90 (0.83–1.01) |                1,049 |
|   1,000 |                  65,204 |                     18.29 (16.75–18.81) |                       5.98 (5.77–7.25) |               10,923 |
|  10,000 |                 659,204 |            1,252.42 (1,250.67–1,269.39) |                    49.12 (48.70–57.36) |              109,925 |

These are workload- and machine-specific timings. The benchmark measures backlog transformation only: it does not prune or rewrite the stored journal, and retained input byte counts are identical across strategies. It is not a browser or persistence benchmark.
