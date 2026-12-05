# Reads, iteration and Caffeine on the `timednode-sharded` branch (2026-12-01)

**Setup**
- **Machine:** the VM of `../2026-11-30-timednode-shards/`: 16 vCPUs, JDK 25.0.5.0.3. Clock source
  `tsc`; one `System.nanoTime()` costs 22 ns here.
- **JMH:** `-Xms2g -Xmx2g`, key-type pollution on, 5 × 1 s warm-up and measurement.
- **Large heap:** `-Xmx36g`, G1, 16 threads, 120 s.
- **Variants:**
  - `ochm`: a standalone map, no TTL;
  - `ochmTtl`: a standalone map, every entry with a TTL of one hour;
  - `ochmCache`: a factory cache with that TTL. It reads the timekeeper's cached tick instead of the
    clock.

*Throughput (ops/µs or M ops/s): HIGHER is better. Time (µs/op), bytes and pauses: LOWER is better.*

## Files

| Files | What | Use |
|---|---|---|
| `reads-{masterochm,branchC,branchF}-{1,2}.json` | reads: master; the branch before the last fix (C); final code (F). Two alternating rounds, quiet machine | **final read numbers** |
| `reads-quiet-check-*.json` | an independent quiet-machine check of master against C (from another session) | confirms C's regressions |
| `jmh-full-*.json` | full read and iteration suite: master and the branch before both read fixes. Run while an IDE was open | iteration numbers only |
| `final-mixed/*.out` | large-heap mixed workload on the final code | final |
| `*.out` (top level) | large-heap comparison with Caffeine and the JDK map; branch before both read fixes | writes, churn, memory |

## 1. Read path: two regressions found and fixed

**First regression: no longer inlined.**
- `liveValue` (value of a found node, or null if expired) had grown from 28 to 48 bytes of bytecode.
  That is over HotSpot's `MaxInlineSize` (35), so the JIT refused to inline it at call sites it does
  not consider hot, such as the walk along a collision chain (`-XX:+PrintInlining`: "failed to
  inline: too big").
- **Effect:** plain hits and misses were 8–10 % slower than master.
- **Fix:** the timed part moved to a separate method, `timedValue`.

**Second regression: the type check at 1M.**
- With 1M entries every lookup waits on cache misses, and `instanceof TimedNode` adds one more
  dependent load. `containsKey` was 18 % slower than master; a variant with no check ran at JDK
  speed.
- **Fix:** a map that never had a TTL (no expiry index) skips the check. That is safe:
  - the index is created before the first `TimedNode` is stored, and never removed;
  - the index field and the node links are volatile, so a reader that sees a `TimedNode` also sees
    the index.
- The method is now 33 bytes.

**Final reads, against master** (mean of 2 rounds, ops/µs):

| | size | master | before last fix | final | final / master | JDK map |
|---|---|---|---|---|---|---|
| `getHit`, no TTL | 1K | 133.3 | 126.5 | 138.6 | **+4 %** | 139.8 |
| `containsKey`, no TTL | 1K | 136.0 | 129.4 | 140.7 | **+3.5 %** | 151.4 |
| `getHit`, no TTL | 1M | 38.2 | 35.2 | 41.3 | **+8 %** | 39.8 |
| `containsKey`, no TTL | 1M | 41.2 | 34.1 | 42.5 | +3 % | 41.1 |
| `getMiss`, all variants | 1K / 1M | | | | −2 … +4 % | |
| `getHit`, factory cache | 1K | 123.4 | 104.3 | 110.6 | **−10 %** | |
| `containsKey`, factory cache | 1K | 125.5 | 109.2 | 112.2 | **−11 %** | |
| hits, factory cache | 1M | | | | +1 … +3 % | |
| hits, standalone TTL map | 1K | 25.9 | 25.9 | 26.4 | +1 … +3 % | |

**What is left: hits on TTL entries in factory caches at 1K are 10 % slower than master.**
- That is about 0.9 ns per hit (9.0 against 8.1 ns), with everything in cache.
- On master the deadline was a field of every node. Now a read tests `instanceof TimedNode`, a
  two-load check because `TimedNode` has a subclass (`TreeNode`), then reads the index field.
- Everything is inlined, on both versions.
- With 1M entries the gap is within error.

## 2. Reads of entries with a TTL cost a clock read (master and branch alike)

A standalone map reads the clock on every hit of an entry with a TTL: 22 ns on this VM, against a
7 ns lookup.
- So such hits run at 26 ops/µs, against 111 for a factory cache, which reads the timekeeper's
  cached tick.
- **Read-heavy TTL data belongs in a factory cache.**
- Misses are not affected.

## 3. Iteration (`jmh-full-*.json`, µs per pass: LOWER is better)

| 1M entries, no TTL | master | branch | JDK map |
|---|---|---|---|
| `forEach` | 14,872 | 12,526 | 11,771 |
| `entrySet` | 15,699 | 13,978 | 13,795 |
| `values` | 15,832 | 14,025 | 13,053 |
| `reduceValues` (sequential) | 15,579 | 13,333 | 12,977 |

- **No TTL:** plain nodes are JDK-sized now, so iteration over 1M entries went from 12–20 % slower
  than the JDK map to 1–7 %.
- **With a TTL:** iteration is 45–72 % slower than the JDK map, on master too.
  - **Correction (2026-12-05):** the explanation below was wrong. The cause was a garbage
    `WriteOp` allocated between consecutive nodes; the check costs about 10 %. Fixed, see
    `../2026-12-05-shared-writeop/`.
  - The clock is read only once per traversal. The cost is the per-entry check loop
    (`advanceLive`), plus the locality of nodes filed into the index.
  - At 1K the branch adds 8–21 % to it.
  - Not tuned yet.

## 4. Against Caffeine and the JDK map on a 36 GB heap

| | ours, standalone | ours, factory cache | Caffeine 3.3.1 | JDK map |
|---|---|---|---|---|
| TTL: loading 100 M, M inserts/s | **21.8** | **19.3** | 6.2 | — |
| TTL: mixed 90/8/2, M ops/s | 15.5 | **17.0** | 11.9 | — |
| TTL: bytes per entry after loading | **83** | **83** | 123 | — |
| TTL: bytes per entry after 120 s mixed | 128 | 132 | 135 | — |
| TTL: put+remove pairs, 50 M live, M/s | 8.8 | **9.6** | 3.0 | — |
| TTL: put+remove, peak heap per live entry | 151 | 166 | **124** | — |
| TTL churn, 3 M/s target: achieved, M/s | **3.0** | **3.0** | 2.7 | — |
| TTL churn: kept entries, peak / ideal | **1.01** | **1.01** | 1.60 | — |
| TTL churn: p99 GC pause, ms | **218** | **219** | 354 | — |
| no TTL: loading, M inserts/s | 37.8 | — | 23.8 | 32.0 |
| no TTL: mixed, M ops/s | **24.2** | — | 17.8 | 22.6 |
| no TTL: mixed, p99 GC pause, ms | 435 | — | 467 | 444 |
| no TTL: bytes per entry | 67 | — | 67 | 67 |

- **Code versions:** loading and mixed rows come from the final code (`final-mixed/`). The others
  come from the branch before the read fixes, which do not affect writes, churn or memory.
- **Run-to-run variation:** loading and pause figures move by about ±15 % between runs. An earlier
  run of mixed without a TTL showed a p99 pause of 563 ms, and loading in a factory cache has varied
  from 19.3 to 22.0 M/s.
- **Where Caffeine wins:** memory held for removed entries. Ours keeps a removed entry reachable from
  the expiry index until compaction (design §9.4).
- **Repeated runs:** the first `removeChurn-ocm*` runs were stopped by the memory watchdog while
  another program held memory; the files hold the repeats.
