# Complete long run on a physical machine (2026-11-28)

Intel i7-3770 (4 cores / 8 hardware threads, CPU frequency scaling on), 15 GB RAM, JDK 25.0.5.0.3,
JMH 1.37, `-Xms2g -Xmx2g`. Caffeine 3.3.1, Coherence CE 26.1.0-0-0. Code: commit 8e46e9f (all fixes,
including index compaction, the no-TTL traversal loop and the get-first pre-check). Same stages and
settings as the VM run in `../2026-11-26-long-run/`, except that multi-threaded benchmarks now use 8
threads (the VM had 4 CPUs). Ran 09:59–12:30; no errors, no OOM, no hung forks.
Interpretation: `docs/design-history.md` §10.12.

In the files, `ocm` is our map and `ocmCache` our CacheFactory cache. In the standard table the column
for our map is `ochm`.

| File | What |
|---|---|
| `standard-table.txt`, `comparison-*-polluted.csv`, `results-*-polluted*.json` | Standard suite (`./bench.sh --pollute`): jdk CHM, ours, Caffeine, Coherence, plus a `-XX:-RestrictContended` pass for ours |
| `caches-*` | Cache suite (`./bench.sh --caches`): TTL and listener cost, 3 forks |
| `churn-*.txt` | Expiry churn: 4 writers, 1 s base TTL, 30 s measured; 1 M/s, 3 M/s, unthrottled |
| `footprint-*.txt` | Retained heap per entry, 1 M entries |

## Our map against the JDK map (standard suite)

*Throughput: HIGHER is better; time per operation: LOWER is better. Delta: positive = ours faster than jdk;
`~` = within the combined 99.9 % error.*

| Benchmark | VM (4 CPUs) | Physical (8 threads) |
|---|---|---|
| Mixed read-heavy / write-heavy, put/remove, compute/merge | −7 % … +7 %, almost all `~` | −7 % … +2 %, mostly `~`; size-while-writing pair −12.8 % (put/remove) and +13.8 % (size) at 1M |
| `putIfAbsentHitConcurrent` 1K | −4.7 % ~ (before get-first) | **+84.5 %** (jdk 343, ours 632, Caffeine 660 ops/µs) |
| `computeIfAbsentHit` 64K | +6.8 % ~ | +13.3 % ~ |
| `getHit` 1 thread 1K / 1M | −3.2 % / −8.5 % ~ | −6.3 % / −3.3 % |
| `containsKey` 1 thread 1K / 1M | −6.9 % / +2.5 % ~ | −12.4 % / −11.4 % |
| `getMiss` 1 thread 1K | — | +11.3 % |
| Iteration 1K (forEach, entrySet, values) | −2 … −8 % | −0 … +1.5 % (no-TTL loop) |
| `reduceValuesSequential` 1K | −28.3 % (before the fix) | −3.6 % |
| Iteration 1M (all forms) | −2 … −15 % | −9 … −13 % |

Iteration at 1M is memory-bound: our node is 8 bytes larger (48 vs 40 bytes per entry, see footprint),
so a full pass touches about 20 % more memory. At 1K, where everything is in cache, the cost is gone. The
planned TimedNode (a separate node class only for entries with a TTL) would remove this. Single-thread
`containsKey`/`getHit` are 3–12 % slower: the read path checks for expiry. Contended reads are within
error.

## Cache suite (ops/µs, HIGHER is better; ratio to ours in parentheses)

| | ocm | ocmCache | Caffeine | Coherence |
|---|---|---|---|---|
| `Ttl.getHit_4t`, default TTL | 87.7 | 362.4 (4.13) | 77.5 (0.88) | 29.9 (0.34) |
| `Ttl.getHit_4t`, per-entry TTL | 87.9 | 361.8 (4.12) | 50.3 (0.57) | 30.3 (0.34) |
| `Ttl.mixed90_10_4t`, per-entry TTL | 85.0 | 189.8 (2.23) | 44.4 (0.52) | 14.7 (0.17) |
| `Ttl.putUpdate_4t`, per-entry TTL | 46.0 | 44.6 (0.97) | 29.0 (0.63) | 1.6 (0.03) |
| `Ttl.putRemove`, per-entry TTL, 1 thread | 5.1 | 6.7 (1.33) | 3.7 (0.72) | 2.6 (0.52) |
| `Listener.putRemove_4t`, sync after lock | 21.8 | — | 28.2 (1.29) | — |
| `Listener.putRemove_4t`, async | — | 9.9 | 8.6 (0.87) | — |
| `Listener.putUpdate_4t`, async | — | 20.3 | 13.2 (0.65) | — |

Same picture as the VM. The cache (cached clock tick) reads 4× faster than the plain map (one
`System.nanoTime()` per read). The only row where Caffeine wins is the 4-thread synchronous listener on
put/remove.

## Churn (1 s TTL, 4 writers)

*Mops/s HIGHER is better; max/ideal LOWER is better (1.3–1.5 is the tick granularity alone).*

| | ocm | ocmCache | Caffeine | Coherence |
|---|---|---|---|---|
| 3 M/s per-entry: max/ideal | 1.20 | 1.39 | 2.47 (only 2.54 Mops/s) | 1.52 (only 1.05 Mops/s) |
| Unthrottled default: Mops/s | 8.53 | 7.99 | 3.53 | 0.97 |
| Unthrottled per-entry: Mops/s | 7.32 | 7.11 | 2.49 | 1.11 |
| Idle 3 s, entries left | all | **0** | all (default) | all |

Unthrottled, our maps run 2–3× faster than Caffeine, so more entries are alive at once (max/ideal
1.8–2.7, about the same as Caffeine at a third of the rate). Only the cache with its timekeeper thread
empties itself with no calls at all.

## Footprint (bytes per entry, LOWER is better)

jdk 40.4 · ours 48.4 (+8, with or without TTL) · Caffeine 40.4 without expiry, 80.4 with expiry ·
Coherence 79.2 without expiry, 119.7–122.5 with expiry. Identical to the VM run.

## After the stress-test fixes (`after-stress-fixes/`)

The stress test (module `ochm-tests-stress`) then found two defects under full-speed put+remove churn:
a compaction sweep that could not finish, and an intake with no limit (`docs/design-history.md` §5.7 "compaction credit",
§5.8, §10.12). The write-path benchmarks were rerun on the fixed code, same settings.

*ops/µs, HIGHER is better; 3 forks, ± 99.9 % error*

| Benchmark | ocm before → after | ocmCache before → after | Caffeine (this rerun) |
|---|---|---|---|
| `Ttl.putRemove` default TTL | 6.87 → 7.33 | 6.76 → 7.37 | 3.99 |
| `Ttl.putRemove` per-entry TTL | 5.08 → **7.08** | 6.74 → 7.18 | 3.67 |
| `Ttl.putUpdate` per-entry TTL | 16.09 → 16.35 | 16.34 → 16.24 | 8.01 |
| `Ttl.putUpdate_4t` per-entry TTL | 45.96 → 46.26 | 44.60 → 44.98 | 27.63 |

No regression. The standalone map's `putRemove` gained 39 %: without a timekeeper the writer itself
runs the sweeps, and a sweep now finishes instead of spending its budget on the newest nodes.
Churn (single 30 s runs, Mops/s HIGHER is better): unthrottled ocm 7.64 / 7.63 (default / per-entry),
ocmCache 8.65 / 7.18, Caffeine 3.64 / 2.63; within the ±10 % run-to-run noise of the morning run.
`stress-600s.log`: the 600 s-per-test stress run, all passing (about 20 billion operations).
