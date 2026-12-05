# 2026-12-05: shared `WriteOp` for listener-free timed writes

**Change:** a timed write on a map without listeners no longer allocates a `WriteOp`. It reuses an
immutable op cached per thread stripe while the tick, deadline and `KEEP_TTL` flag match
(`ObservableConcurrentHashMap.sharedOp`; architecture §7.3).

**Why:** the per-write `WriteOp` was garbage allocated between consecutive `TimedNode`s, so a freshly
filled TTL map spread its nodes over about twice the memory, and iteration read garbage cache lines.
The previous explanation ("the per-entry check loop", 2026-12-01 README) was wrong: switching the
check off saved only about 10 %, and a full GC (which compacts the garbage away) removed most of the
gap.

**Setup:** 16 vCPUs (Xeon E7-8890 v3 VM), JDK 25.0.5, `bench.sh --quick -f 2` (2 forks × 3
iterations), default heap. "before" is commit `5596afc`, built in a separate worktree with the same
benchmark code; "after" is the change. The variants are new `IterationBenchmark` options:
- `seq`: keys `0..n-1` (the default; each node in its own bin, in allocation order);
- `scr`: `-Dbench.keys=scrambled`, keys `i * 0x9E3779B1` (random memory order, like real keys);
- `gc`: `-Dbench.gcAfterSetup=true`, a full GC after filling (the compacted layout of a long-lived map).

## Iteration over a TTL map (`ochmTtl`): ns per entry, LOWER is better

| benchmark | size | jdk | before | after | after / jdk |
|---|---|---|---|---|---|
| **seq** `forEach` | 1M | 11.5 | 20.5 | **14.4** | 1.26× |
| **seq** `entrySet` | 1M | 12.6 | 18.6 | **15.2** | 1.20× |
| **seq** `values` | 1M | 11.9 | 21.6 | **14.9** | 1.25× |
| **seq** `reduceValues` (sequential) | 1M | 15.3 | 23.5 | **16.3** | 1.07× |
| seq `forEach` / `entrySet` / `values` / `reduce` | 1K | 6.5 / 7.4 / 6.4 / 8.8 | 7.4 / 8.4 / 8.2 / 12.1 | 7.4 / 8.8 / 6.6 / 13.2 | 1.04–1.49× |
| gc `forEach` / `entrySet` / `values` / `reduce` | 1M | 11.6 / 14.4 / 11.7 / 13.8 | 14.9 / 15.2 / 14.6 / 16.8 | 14.8 / 15.1 / 14.2 / 16.6 | 1.05–1.28× |
| scr `forEach` / `entrySet` / `values` / `reduce` | 1M | 94.5 / 83.0 / 81.1 / 114.7 | 122.0 / 82.7 / 85.5 / 128.1 | 117.3 / 90.8 / 90.1 / 133.1 | 1.09–1.24× |

- **Fresh map, sequential keys, 1M:** 1.5–1.9× the JDK map before, 1.07–1.26× after. (On
  2026-12-01, on a busier machine, "before" measured up to 3.5×.)
- **After a full GC** before and after are equal: the garbage between nodes was the cause.
- **Scrambled keys** (every map misses the cache on each entry): before and after within noise,
  9–24 % behind the JDK map.
- **What remains:** the 8-byte larger `TimedNode` (1M) and the per-entry expiry check, which shows
  most at 1K in `reduceValuesSequential` (1.5×).

A small probe (single JVM, `forEach`, 1M sequential keys) gave the same picture: 40.3 → 16.2 ns per
entry (jdk 13.5), and bytes allocated while filling 1M TTL entries 128 → 57 per entry (jdk 49).

## TTL writes (`CacheTtlBenchmark`): ops/µs, HIGHER is better

| benchmark | TTL | threads | before | after |
|---|---|---|---|---|
| `putUpdate` | default | 1 | 7.16 ± 0.30 | **8.10 ± 0.15** (+13 %) |
| `putUpdate_4t` | default | 4 | 21.31 ± 0.36 | **24.24 ± 0.53** (+14 %) |
| `putUpdate` | per entry | 1 | 7.35 ± 0.16 | 7.84 ± 0.92 (~) |
| `putUpdate_4t` | per entry | 4 | 21.80 ± 0.55 | 20.93 ± 1.71 (~) |
| `putRemove` | default / per entry | 1 | 3.79 / 3.84 | 3.86 / 3.84 (~) |

Columns are the standalone map (`ocm`). With the default TTL, writes in one tick share a deadline, so
the cached op is reused and updates gain 13–14 %. Per-entry TTLs that differ per write miss the cache
and allocate as before. `putRemove` is dominated by the index and the removal.

Files: `before-*` and `after-*` (JMH JSON and the runner logs).
