# Large-heap comparison with G1 (2026-11-30)

OCHM (standalone `ocm` and factory cache `ocmCache`) against Caffeine 3.3.1 and the JDK's
`ConcurrentHashMap` (`jdk`), on a **36 GB heap** with **G1** at its default settings. Above 32 GB the
JVM turns compressed oops off (`compressedOops=false` in every result), so every reference is 8 bytes.

**Setup**
- **Machine:** VM with 16 vCPUs (Xeon E7-8890 v3), 48 GB RAM; JDK 25.0.5.0.3.
- **Code:** `-Xmx36g -XX:+UseG1GC`, plus the four `--add-exports`.
- **Harness:** `ochm-tests-jmh/large-heap.sh` running `org.ochm.bench.LargeHeapRunner`, one JVM per
  workload and variant, 16 worker threads.
- **Sizes:** 100 M keys (populate, mixed); 3 M inserts/s with a 30 s TTL, about 90 M live (churn);
  50 M live keys (removeChurn); 180 s per measured phase.
- **Keys:** `Integer` keys, each entry's key object also being its value. The memory figures therefore
  include one 16-byte `Integer` per entry.
- **Memory:** "live heap" is the heap used after two explicit full GCs. Pause statistics exclude those
  explicit GCs.
- **Variants:** `:none` = no expiry; `:default` = a default TTL (1 h, or 30 s in churn).
- **Files:** `results.txt` (one RESULT line per run), `*.out` (per-run progress), `gc-logs.tar.gz`
  (`-Xlog:gc*` for every run).

The code measured includes the 2026-11-30 fixes: lock-free read maintenance and monotonic
visibility (`docs/architecture.md` §9.1, §11.3).

## Memory per entry (populate, 100 M entries)

*Bytes per entry, including one `Integer` as key and value. LOWER is better.*

| | no expiry | with expiry |
|---|---|---|
| jdk | 67.2 | — |
| ocm / ocmCache | 83.1 | 83.2 |
| Caffeine | 67.1 | 123.2 |

- **Without compressed oops OCHM costs +16 B per entry** (node 56 B against 40 B), not the +8 B
  measured with compressed oops: `deadline` no longer fits in padding, and `nextExpiry` is now 8 bytes.
- **With expiry**, OCHM still uses 40 B per entry less than Caffeine.

## Throughput

*Million operations per second, 16 threads. HIGHER is better.*

| Workload | jdk | ocm:none | Caffeine:none | ocm:default | ocmCache:default | Caffeine:default |
|---|---|---|---|---|---|---|
| populate 100 M (inserts) | 38.6 | 30.7 | 24.8 | 8.2 | 9.0 | 6.1 |
| mixed: 90 % get, 8 % put, 2 % remove | 21.5 | 23.6 | 19.1 | 17.0 | 20.4 | 12.1 |
| removeChurn: put + remove pairs | 25.1 | 23.1 | 17.4 | 3.3 | 3.9 | 3.0 |
| churn at 3 M inserts/s target | 3.00 (ideal) | — | — | 3.00 | 3.00 | **2.45** (can't keep up) |

- **Untimed:** OCHM is on par with the JDK map and ahead of Caffeine.
- **Timed reads and mixed load:** the factory cache is 1.7× Caffeine, and the standalone map 1.4×.
- **Timed write-heavy load is capped by the single drainer.** Inserts with a TTL reach about 8–9 M/s
  and put+remove pairs about 3.3–3.9 M/s, against about 30 M/s and 23 M/s untimed. Since the intake
  back-pressure fix (2026-11-28), writers wait for the one thread that files their entries into the
  wheel. Caffeine has the same shape (one maintenance thread at a time) and is slower still. This is
  the main scalability limit found here.

## Expiry churn (3 M inserts/s, TTL 30 s, ideal 90 M live)

*Kept / ideal: LOWER is better (1.0 = expired entries removed at once).*

| | jdk (removes its own old keys) | ocm | ocmCache | Caffeine |
|---|---|---|---|---|
| achieved rate (M/s, HIGHER is better) | 3.00 | 3.00 | 3.00 | 2.45 |
| kept / ideal, mean | 1.000 | 1.006 | 1.015 | 1.053 |
| kept / ideal, max | 1.000 | 1.009 | 1.023 | 1.476 |
| GC pause p99 (ms, LOWER is better) | 201 | 197 | 194 | 319 |
| GC pauses in 180 s | 43 | 49 | 49 | 91 |
| peak RSS (GB, LOWER is better) | 14.5 | 16.7 | 16.7 | **34.1** |
| entries left after 40 s idle | 90 M (no expiry) | 90 M | **0** | 35 M |

- **OCHM keeps its index within 1–2 % of the ideal** at 90 M live entries.
- **Caffeine falls behind:** it can't sustain the rate, and its peaks reach 1.48× the ideal. Its
  process needed twice the resident memory.
- **Only the factory cache cleans up with no calls at all** (its timekeeper).
- Caffeine's end-of-run heap is not comparable: its asynchronous maintenance kept expiring entries
  after the writers stopped.

## Memory kept for removed entries (removeChurn, 50 M live, 1 h TTL)

*Live heap after full GC, sampled every 30 s, GB. LOWER is better.*

| | samples | per live entry (max) |
|---|---|---|
| jdk | 3.38 flat | 67.7 B |
| ocm:none | 4.18 flat | 83.8 B |
| Caffeine:none | 3.38 flat | 67.7 B |
| ocm:default | 7.64, 5.95, 4.32, 6.31, 7.52, 4.75 | **152.7 B** |
| ocmCache:default | 7.53, 5.50, 4.38, 5.35, 6.86 | **150.6 B** |
| Caffeine:default | 6.18 flat | 123.8 B |

- **A removed TTL entry stays reachable from OCHM's expiry wheel** until compaction sweeps it, or
  until its deadline comes round. The wheel's lists are singly linked and owned by the drainer, so a
  writer cannot unlink a node (architecture §9.4).
- **Compaction keeps it bounded, by design:** a sweep starts when the index holds more than about
  twice the live entries. The live heap therefore oscillates between 1× and about 1.8× the entries'
  own size, never more over the 3 minutes.
- **Under this workload OCHM's memory advantage with expiry disappears.** Its peak (7.6 GB) exceeds
  Caffeine's flat 6.2 GB, and its average (about 6.1 GB) roughly equals it. The same effect raises the
  mixed workload's end-of-run heap: 151–162 B per live entry against 83 B after populate. Mixed has
  2 % removes, and puts recreate removed keys.
- Not a leak: the samples go back down after each sweep.

## GC behaviour

- **Mixed:** pauses of 400–600 ms at p50 for **every** implementation. These are young pauses, with
  about 12 % of the time in GC. With 100 M entries in the old generation, every put dirties cards in
  the huge table array, and G1 must scan them. That is the likely cause (not measured
  separately); either way the cost comes from the workload and the heap shape, not from any one map.
- **removeChurn, `ocm:none`:** **12 full GCs** (about 1.1 s each, 36.8 GB → 4.0 GB) and 8 evacuation
  failures. No other run had a full GC; the JDK map's heap reached 36.4 GB in the same workload, but
  G1 kept up.
  - **What the workload does:** it promotes every entry, then frees it about 2 s later, at 25 M pairs/s.
  - **What tipped it:** OCHM's 40 % larger nodes (56 B against 40 B without compressed oops) produce
    40 % more old-generation garbage. That pushed G1 past what concurrent marking could reclaim in
    time.
  - **Not a leak:** the live heap stayed flat at 4.18 GB.
  - **What would remove it:** `TimedNode`, which gives untimed entries the JDK's 40 B node.

## What these results mean for users

- **Prefer heaps of 32 GB or less** where possible, or try `-XX:+UseCompactObjectHeaders`. Above
  32 GB every OCHM node costs 16 B more, not 8.
- **Remove-heavy caches with long TTLs** keep up to about the live set again in removed entries until
  compaction sweeps them. Size the heap for about 1.8× the entries in that case. A shorter TTL bounds
  it too: a removed entry is dropped when its deadline comes round.
- **Write-heavy TTL workloads on many cores are limited by the single drainer**, at about
  8–9 M timed inserts/s here.

## Addendum: earlier index sweeps, tried and rejected

**Question.** Can faster index sweeps lower the memory kept for removed entries (removeChurn above)?

**Two knobs.**
- When a sweep starts: index garbage above 1× the entries today.
- How fast it runs: 2 extra node visits per node the intake files today.

**Setup.** Same machine and heap as above: removeChurn, `ocm:default`, 50 M live keys, live heap sampled every 10 s (`--sample-s`).

*Pairs/s: HIGHER is better; peak bytes per entry: LOWER is better (the entries alone take 84 B).*

| Sweep at garbage / visits per filed node | pairs/s (M) | live heap range (GB) | peak B/entry |
|---|---|---|---|
| 100 % / 2 (current) | 3.49 | 4.37 – 7.55 | 151 |
| 25 % / 2 | 3.30 | 4.26 – 7.63 | 153 |
| 25 % / 4 | 2.51 | 4.25 – 5.38 | 108 |
| 50 % / 4 | 3.62 | 4.24 – 5.83 | 117 |
| 100 % / 4 | 2.95 | 4.24 – 7.71 | 154 |
| 50 % / 6 | 3.17 | 4.20 – 5.96 | 119 |
| 50 % / 8 | 3.21 | 4.31 – 5.56 | 111 |

**What the table shows.**
- Both knobs are needed: starting earlier alone, or running faster alone, did not lower the peak.
- Single runs vary by about ±10 %, which hid the cost; a controlled A/B was needed.

**Controlled A/B** (180 s, 30 s sampling, runs alternating, old against 50 % / 4):

| Run | pairs/s (M) | peak B/entry |
|---|---|---|
| old 1 | 3.33 | 155 |
| new 1 | 2.85 | 115 |
| old 2 | 3.94 | 156 |
| new 2 | 3.41 | 118 |

With 50 % / 4, end-of-run heap in the mixed workload also fell: 151 → 135 B (standalone), 162 → 116 B (factory cache).

**Decision: keep the old sweeps.**
- **Gain:** −25 % peak memory in remove-heavy TTL caches.
- **Cost:** −13 to −15 % put+remove throughput at full speed on 16 threads. The extra visits run on the single drainer thread, which already limits TTL writes.
- Throughput was preferred. Lowering the retention without that cost needs a parallel index (several drainers), or unlinking removed nodes (+8 B per entry).
