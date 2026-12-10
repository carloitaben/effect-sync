# Conflict lookup and materializer benchmark

Run with `RUN_CONFLICT_BENCH=1 pnpm exec vitest run test/journal-conflict-index.bench.test.ts` and `RUN_MATERIALIZER_BENCH=1 pnpm exec vitest run test/materializer.bench.test.ts`. Latest conflict JSON is retained at `/private/var/folders/t5/tmtpscgs6xnbngttgk7gkkv00000gp/T/opencode/conflict-bench-positive-time.log`; latest materializer JSON is retained at `/private/var/folders/t5/tmtpscgs6xnbngttgk7gkkv00000gp/T/opencode/hardening-validation/materializer-benchmark-latest.log`. Earlier benchmark results below are historical.

## Conflict lookup

Latest run: Node v26.12.1, generated workload fixture, two warmups and seven timed repeats (median and min/max range). IDs use native `EventJournal.makeEntryIdUnsafe`, so their random bytes are not deterministic; both algorithms use the same materialized fixture. Fixture times are `10,000 + i` ms and query times are `1,000 - (i % 100)` ms: positive timestamps avoid clamping and guarantee every query ID is older. Every `.filter` and index result is consumed into and checked against the same checksum. Counts are measured from actual buckets. Unique-key queries hit existing keys; hot is one event/key. Indexed total includes the build, also reported separately.

Prior measurements from the negative-time fixture are superseded because `makeEntryIdUnsafe` clamps negative timestamps; their raw output is retained at `/private/var/folders/t5/tmtpscgs6xnbngttgk7gkkv00000gp/T/opencode/conflict-bench-single.log` as historical, not valid comparative evidence.

|       N | workload |    matches |  filter median (range) ms | indexed incl. build median (range) ms | build median ms |
| ------: | -------- | ---------: | ------------------------: | ------------------------------------: | --------------: |
|     100 | unique   |        100 |       0.131 (0.126–0.136) |                   0.032 (0.021–0.040) |           0.009 |
|     100 | mixed    |        172 |       0.126 (0.126–0.135) |                   0.026 (0.025–0.039) |           0.007 |
|     100 | hot      |     10,000 |       0.423 (0.355–1.027) |                   0.322 (0.272–0.350) |           0.002 |
|   1,000 | unique   |        100 |       1.212 (1.209–1.221) |                   0.075 (0.072–0.076) |           0.064 |
|   1,000 | mixed    |      1,576 |       1.155 (1.151–1.193) |                   0.082 (0.081–0.087) |           0.015 |
|   1,000 | hot      |    100,000 |       4.288 (3.915–4.969) |                   3.272 (3.127–4.512) |           0.014 |
|  10,000 | unique   |        100 |      9.640 (9.553–10.252) |                   0.584 (0.549–2.344) |           0.574 |
|  10,000 | mixed    |     15,632 |    12.795 (12.773–13.417) |                   0.917 (0.854–0.966) |           0.165 |
|  10,000 | hot      |  1,000,000 |    38.045 (38.006–38.380) |                30.090 (30.006–30.539) |           0.111 |
| 100,000 | unique   |        100 | 361.983 (354.332–398.056) |                16.014 (11.233–43.606) |          15.919 |
| 100,000 | mixed    |    156,264 | 275.619 (275.108–281.427) |                23.569 (22.785–27.451) |           3.569 |
| 100,000 | hot      | 10,000,000 | 602.219 (453.324–632.517) |             441.639 (436.228–483.013) |           1.101 |

These are synthetic lookup measurements, not browser or end-to-end projection latency. At high conflict density the index still traverses and returns the same large output; the hot result is not bounded mutation cost.

### Single-missing-entry total cost

The same harness also measures one incoming query, including index construction in indexed total (two warmups, seven repeats). Node v26.12.1; medians in ms (min–max). Checksums are compared on every timed run.

|       N | workload | filter median (range) ms | indexed incl. build median (range) ms | matches |
| ------: | -------- | -----------------------: | ------------------------------------: | ------: |
|     100 | unique   |   0.0037 (0.0028–0.0064) |                0.0147 (0.0113–0.0182) |       1 |
|     100 | mixed    |   0.0023 (0.0023–0.0047) |                0.0076 (0.0067–0.0173) |       2 |
|     100 | hot      |   0.0058 (0.0049–0.0180) |                0.0112 (0.0077–0.0153) |     100 |
|   1,000 | unique   |   0.0102 (0.0102–0.0223) |                0.0643 (0.0625–0.0661) |       1 |
|   1,000 | mixed    |   0.0105 (0.0104–0.0140) |                0.0312 (0.0289–0.8876) |      16 |
|   1,000 | hot      |   0.0470 (0.0465–0.0507) |                0.0505 (0.0499–0.0520) |   1,000 |
|  10,000 | unique   |   0.0862 (0.0860–0.0998) |                0.6053 (0.5428–3.1610) |       1 |
|  10,000 | mixed    |   0.1263 (0.1257–0.1268) |                0.1745 (0.1703–0.1783) |     157 |
|  10,000 | hot      |   0.4723 (0.4681–0.5179) |                0.5016 (0.4976–0.5271) |  10,000 |
| 100,000 | unique   |   4.9475 (4.6731–5.8538) |             17.1018 (13.2942–18.7241) |       1 |
| 100,000 | mixed    |   2.7863 (2.6227–3.1693) |                3.9111 (3.8599–7.1632) |   1,563 |
| 100,000 | hot      |   6.2483 (6.1311–7.5013) |                5.6835 (5.6104–7.0127) | 100,000 |

Single-query totals show `.filter` faster for unique and mixed fixtures at every N measured; hot differs little and ranges overlap at larger N. This is microbenchmark evidence only, not a global performance claim or materializer timing.

## Fake IndexedDB materializer

Native production materializer and query builder using `fake-indexeddb`, no production hooks or browser server. One sample per scenario, Node v26.12.1; timings in ms. Sizes 100/1,000/10,000 were run; 100,000 was intentionally not attempted. The cold number includes writing the seeded journal and first apply; warm is no-op apply; append includes one new local entry plus apply; rebuild is explicit rebuild. Remote catchup imports 100 entries at N=100 and 256 at larger N (a bounded stress amount), then applies each import chunk. Rows and progress are batched by the production implementation into one write transaction per apply, and a non-empty apply publishes one post-commit notification. The reported transaction/notification counts are observed successful non-empty applies; notifications follow the production `complete` path and are not independently subscribed/timed.

|      N | cold seed+apply | warm no-op | one append+apply | remote catchup: chunk→ms / commits=notifications      | rebuild |
| -----: | --------------: | ---------: | ---------------: | ----------------------------------------------------- | ------: |
|    100 |            37.0 |        3.7 |              4.7 | 16→68.8/7; 64→33.4/2; 256→36.8/1; all(100)→31.8/1     |   118.2 |
|  1,000 |           156.2 |       22.3 |             27.9 | 16→566.4/16; 64→253.1/4; 256→101.3/1; all→107.6/1     |   511.0 |
| 10,000 |         1,879.8 |      347.9 |            338.4 | 16→5,304.6/16; 64→1,474.6/4; 256→423.5/1; all→403.5/1 | 8,494.4 |

Chunk size changes remote import/apply frequency, not a production batch API: the native materializer already commits all missing entries and progress together and emits one notification per successful commit. Each catchup scenario uses a distinct remote-entry fixture. This is evidence for choosing ingest/apply cadence, not a recommendation to split rebuild transactions. Rebuild remains one atomic transaction; chunked rebuild would change failure/consistency semantics and is out of scope.

The benchmark now separates seed-write time from cold first apply and emits per-scenario counts for journal entry reads/read entries and prepare calls/conflict entries consumed, plus process `rss`/`heapUsed` snapshots before and after the cold and remote workloads. Memory is process-wide point-in-time and subject to GC noise; it is not peak, per-operation, browser heap, or IndexedDB storage. Successful non-empty applies are counted; corresponding notifications are labeled inferred, not independently observed.

Latest run: Node v26.12.1, fake IndexedDB, one sample per scenario, direct test-only `EventJournal.EventJournal.of` decoration and `BookmarkProjection.prepare` wrapper. Seed timing excludes first apply. Cold counts were one journal read of N entries and N prepare calls for each N; warm apply performed one read of N and zero prepares. Conflict entries consumed were zero in cold replay and all append scenarios. `entriesRead` sums the lengths returned by instrumented journal reads, not payload bytes. No production/source hooks were added.

|      N | seed write ms | cold apply ms | warm apply ms | append+apply ms | rebuild ms | cold RSS before→after MiB | cold heapUsed before→after MiB |
| -----: | ------------: | ------------: | ------------: | --------------: | ---------: | ------------------------: | -----------------------------: |
|    100 |          12.2 |          17.8 |           3.2 |             3.7 |       95.9 |                   137→147 |                          45→51 |
|  1,000 |          66.2 |          72.0 |          30.0 |            25.6 |      486.9 |                   365→375 |                          44→60 |
| 10,000 |         838.1 |         792.8 |         307.5 |           322.6 |    7,331.7 |               1,227→1,790 |                         70→108 |

Remote catchup used 100 entries at N=100 and 256 at larger N. Per cadence, `reads/read entries/prepare calls/conflicts consumed; successful nonempty commits; elapsed ms`:

|      N | chunk 16                      | chunk 64                   | chunk 256                | all                        |
| -----: | ----------------------------- | -------------------------- | ------------------------ | -------------------------- |
|    100 | 7/1,143/100/0; 7; 50.8        | 2/566/100/0; 2; 35.7       | 1/401/100/0; 1; 25.4     | 1/501/100/0; 1; 34.8       |
|  1,000 | 16/18,192/256/0; 16; 527.5    | 4/5,668/256/0; 4; 193.4    | 1/1,769/256/0; 1; 88.8   | 1/2,025/256/120; 1; 95.0   |
| 10,000 | 16/162,192/256/0; 16; 5,078.8 | 4/41,668/256/0; 4; 1,351.7 | 1/10,769/256/0; 1; 382.0 | 1/11,025/256/131; 1; 380.2 |

Successful nonempty commits are observed from `apply` results. Notifications are inferred from the production post-commit path, not independently subscribed or counted. Memory snapshots for each remote scenario are included in emitted JSON; all memory values are process-wide point-in-time and GC-sensitive, not peak/per-operation/browser heap or IndexedDB storage. No 100,000-entry fake-IDB run was attempted. No old-materializer benchmark is included: substituting the original implementation through module mocks risks Effect module-identity divergence, and duplicating its logic would not be faithful. Index-vs-filter remains the algorithmic comparison.

### Latest native-remote-fixture verification

After replacing the unchecked string remote-ID fixture with `EventJournal.makeRemoteIdUnsafe()` per import chunk, the opt-in materializer benchmark passed once with the corrected fixture. Command: `RUN_MATERIALIZER_BENCH=1 pnpm exec vitest run test/materializer.bench.test.ts --reporter=verbose`; Node v26.12.1, fake IndexedDB/native query builder. Structured JSON is retained at `/private/var/folders/t5/tmtpscgs6xnbngttgk7gkkv00000gp/T/opencode/hardening-validation/materializer-benchmark-latest.log`.

|      N | cold apply ms | warm apply ms | append+apply ms | rebuild ms | remote catchup ms (chunk 16 / 64 / 256 / all) |
| -----: | ------------: | ------------: | --------------: | ---------: | --------------------------------------------: |
|    100 |          18.0 |           3.2 |             3.9 |      104.3 |                     58.8 / 31.1 / 33.5 / 28.2 |
|  1,000 |          85.0 |          22.7 |            32.2 |      493.9 |                   540.5 / 197.2 / 92.8 / 97.6 |
| 10,000 |         802.9 |         303.7 |           303.5 |    7,652.6 |             5,013.3 / 1,309.2 / 387.9 / 407.2 |

This is one sample per scenario, not a statistical comparison. Counts, memory snapshots, and full precision timings are in the structured log; these timing figures supersede prior materializer timings as the latest run. Chunk calls still use the existing benchmark algorithm; only remote fixture IDs changed, with one native-generated remote ID per import chunk.
