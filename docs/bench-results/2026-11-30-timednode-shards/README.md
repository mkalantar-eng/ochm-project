# `TimedNode` and the sharded expiry index against master (2026-11-30)

Branch `timednode-sharded` against master (ced3002), same machine, same session.

**Setup**
- **Machine:** VM with 16 vCPUs (Xeon E7-8890 v3), JDK 25.0.5.0.3, `-Xmx36g -XX:+UseG1GC`.
  Compressed oops are off above 32 GB.
- **Harness:** `LargeHeapRunner` (`ochm-tests-jmh/large-heap.sh`), 16 threads, 120 s per measured
  phase.
- **How master was run:** its `ochm` classes were compiled into a separate directory and put first
  on the classpath.
- **Runs:** `*-master.out` and `*-branch.out` alternate per workload (the first branch version).
  `*-branch2.out` is the final branch, after the shard fields were padded and writers were made to
  read only their own shard on most writes; it was compared with the same `*-master.out`.

*Throughput: HIGHER is better. Bytes per entry: LOWER is better (one `Integer` key, also used as
value, included).*

## Entries without a TTL (`ocm:none`, 100 M keys)

| | master | branch |
|---|---|---|
| bytes per entry | 83.1 | **67.1** (the JDK map: 67.2) |
| loading, M inserts/s | 28.4 | **37.0** (the JDK map: 38.6) |
| mixed 90/8/2, M ops/s | 24.8 | 24.2 |

Plain entries now use the JDK's node (40 B without compressed oops), not one with two extra fields
(56 B).

## Entries with a TTL

| | master | branch (final) | |
|---|---|---|---|
| loading 100 M, standalone, M inserts/s | 8.90 | **18.07** | 2.0× |
| loading 100 M, factory cache, M inserts/s | 9.66 | **20.94** | 2.2× |
| put+remove pairs, 50 M live, standalone, M/s | 3.86 | **9.34** | 2.4× |
| put+remove pairs, 50 M live, factory cache, M/s | 4.83 | **9.72** | 2.0× |
| mixed 90/8/2, standalone / factory cache, M ops/s | 15.5 / 17.2 | 15.6 / 17.0 | same |
| churn 3 M/s, TTL 30 s: kept / ideal, mean (LOWER is better) | 1.006 / 1.015 | 1.005 / 1.006 | same |
| bytes per entry | 83.2 | 83.1 | same |
| put+remove: peak live heap per entry (LOWER is better) | 149–150 | 150–156 | same |

- **Why TTL writes are faster.** They no longer all wait for one drainer. With 4 shards on 16 CPUs,
  four drainers file and expire in parallel.
- **What is left.** The rest of the gap to plain writes is per-write work: a clock read, a larger
  node, a `WriteOp` per write, and the drains themselves. A profile of TTL loading showed about 28 %
  of the time in young-GC pauses.
- **Memory kept for removed entries is unchanged.** That is the separate issue, measured in
  `../2026-11-30-large-heap-g1/` (addendum).

## Profiling note (first branch version)

The first sharded version loaded only 11–12 M TTL inserts/s. A Flight Recorder profile showed half
the samples in the per-write check of the shards' drain gates:
- every write read every shard's `due`, `drainStatus` and `lastDrainedTick`;
- those fields shared cache lines with counters the drainer writes for every node it moves.

Padding the gate fields, and checking only the writer's own shard on 3 writes in 4, raised loading
to 18–21 M/s. Disabling the 1-in-4 scan of all shards did not change throughput (20.1–20.8 M/s), so
the scan that guarantees no shard starves costs nothing measurable.
