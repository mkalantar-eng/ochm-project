# Session transcript: ConcurrentHashMap copy — benchmarking, padding fix, expiry, events and CacheFactory

- **Session IDs:** `f4dee967-62a4-440e-bc90-35fde1994e27` (§1–21, 2026-11-23 – 2026-11-25); `97338bb7-cea8-4941-ab37-db5256b7378a` (§22–37, 2026-11-26)
- **Dates:** 2026-11-23 – 2026-11-26
- **Project:** `observable-map` (`switchx.research.ConcurrentHashMap`, a copy of the JDK 25 `java.util.concurrent.ConcurrentHashMap`, imported from tag `jdk-25.0.5.1-ga`; **renamed `switchx.research.ObservableConcurrentHashMap` in §31**, earlier sections keep the old name)
- **Environment:** Linux, 8 CPUs, JDK 25.0.5.0.3 at `/opt/java/jdk-25.0.5.0.3` (default `java`/`mvn` run on JDK 1.8), Maven 3.9.9, JMH 1.37. **From §22:** 4 CPUs, JDK 25 at `/usr/lib/jvm/java-25-openjdk` (the `/opt/java` JDK is gone), Maven 3.9.4, JUnit 6.1.3.

User messages are quoted verbatim. Assistant replies are reproduced in full or near full; tool activity (commands run, files edited) is summarized in *italic notes*.

Commits produced on branch `expiry-events` (from `perf-benchmarks`, nothing pushed), §22–36 (later commits: see `git log`):

```
cefd9d6 Refactor: ObservableMap interface, single flush on close, small cleanups
04cceda Rename switchx.research.ConcurrentHashMap to ObservableConcurrentHashMap
24878a0 Add session transcript; make bench.sh find JDK 25
996c0ce Add mode D async event delivery and destroyCacheNow (phase 2 step 3)
b7569be Add CacheFactory, named caches and the shared timekeeper (phase 2 step 2)
a9c6947 Add map events: listeners, causes, delivery modes A/B, clear modes
282f5c2 Add per-entry expiry core (phase 1) to the ConcurrentHashMap fork
f2259e2 Upgrade deps.
```

Commits produced on branch `perf-benchmarks` (`master` left at `98c6952`, nothing pushed), §1–21:

```
7764dd9 Add --pollute benchmark option for fair JIT type profiles
fc586c0 Pad CounterCell manually instead of relying on @Contended
4d7760c Make ConcurrentHashMap copy build outside java.util.concurrent; add JMH benchmarks
98c6952 Fix POM error
f50397f Imported from jdk-25.0.5.1-ga tag
```

---

## 1. Writing the performance tests

> **User:** your modification for original ConcurrentHashMap are built successfully. now i want you to write performance tests to test this map against original unmodified jdk 25

*Explored the project. Findings: the only source is `src/main/java/switchx/research/ConcurrentHashMap.java`; the uncommitted diff makes it compile outside `java.util.concurrent` (package-private `Helpers.mapEntryToString` inlined; `ThreadLocalRandom.getProbe/localInit/advanceProbe` replaced by `SharedSecrets.getJavaUtilConcurrentTLRAccess()`), and `pom.xml` pins versions and adds `--add-exports` for `java.base` internals. Default `java` is 1.8; JDK 25 found at `/opt/java/jdk-25.0.5.0.3`. Noted that `CounterCell` is annotated `@jdk.internal.vm.annotation.Contended` and `NCPU` is `@Stable`, both of which HotSpot only honours for boot/platform-loader classes.*

*Built a JMH suite (25 benchmarks) in `src/test/java/switchx/research/bench/`, added `jmh-core` (test scope) and the JMH annotation processor (testCompile only) to `pom.xml`, wrote `CompareRunner` (runs both maps, then switchx again with `-XX:-RestrictContended`, prints a comparison table, writes CSV/JSON) and `bench.sh` (pins JDK 25). Fixed a JMH 1.37 issue where results were dropped from `Runner.run()`'s collection when benchmarks with different parameter sets were mixed, by giving all benchmarks the same `{impl, size}` params. Ran a smoke test.*

**Assistant:**

I've written a JMH benchmark suite that compares your modified `switchx.research.ConcurrentHashMap` with the unmodified `java.util.concurrent.ConcurrentHashMap` from JDK 25. It builds and runs, but I've only run very short smoke tests, not the full suite.

**How to run it:**
```
./bench.sh                     # full suite, about 1 hour
./bench.sh --quick             # about 15–20 minutes
./bench.sh --quick WriteBenchmark -p size=1000 -prof gc   # other JMH options pass through
```
`bench.sh` uses `/opt/java/jdk-25.0.5.0.3` by default, because your default `java` and `mvn` are 1.8. Each run prints a side-by-side table: score ± error for each map and a delta column, where positive means switchx is faster. It also saves CSV and JSON under `target/jmh-results/`.

**What's covered** (25 benchmarks in `src/test/java/switchx/research/bench/`):

| Class | What it measures |
|---|---|
| `ReadBenchmark` | `get` for present and missing keys and `containsKey`, on 1 thread and on all 8, maps of 1K and 1M entries |
| `WriteBenchmark` | remove-then-put (changes the size, so it goes through `addCount` and the probe code you replaced), plus overwriting an existing key and `putIfAbsent` on a present key |
| `ComputeBenchmark` | `merge` on a few hot keys and on many keys, `computeIfAbsent` when the key exists and when it doesn't |
| `PopulateBenchmark` | building a map from empty: with resizes, presized, and from parallel threads |
| `IterationBenchmark` | iterators, `forEach`, `size()`, `reduceValuesToLong` sequential and parallel |
| `MixedBenchmark` | readers and writers at the same time: 6/2, 2/6, and one thread calling `size()` while 7 write |

Each forked JVM loads only one of the two maps, and both get identical JVM flags.

**One thing that will skew the results.** `CounterCell` is marked `@Contended`. HotSpot only honours that annotation for JDK classes unless the JVM is started with `-XX:-RestrictContended`. In your copy the counter cells lose their padding and share cache lines between threads. The runner therefore runs your map a second time with that flag, as its own column, so you can see how much is padding and how much is your code changes. `--no-contended-variant` skips that run. The `@Stable` on `NCPU` is ignored too, but that should make almost no difference.

**Early signal (smoke run, 2 × 300 ms iterations, size 1000, so only a rough indication):**
- **Concurrent remove-then-put, 8 threads:** switchx was about 34% slower than the JDK map. With `-XX:-RestrictContended` it was about 12% faster.
- **Read-heavy mixed workload:** the writer threads were about 27% slower.
- **Reads and hot-key `merge`:** about the same for both.

That points to the lost `CounterCell` padding as the main cost, not the `SharedSecrets` probe access. A full run is needed to confirm it.

**Changes to your project:**
- **`pom.xml`:** added `jmh-core` 1.37 as a test dependency, and the JMH annotation processor for test compilation only.
- **`bench.sh`:** the launcher script, new.
- **`CompareRunner`:** runs both passes and builds the comparison table. All benchmarks share the same `impl` and `size` parameters. JMH 1.37 dropped some results from its output when benchmarks with different parameters ran together, and this works around that.

Nothing is committed.

---

## 2. Why the copy was 27% slower

> **User:** i do not understand why the new impl. is 27% slower than the original one

**Assistant:**

Almost certainly the cause is not your code changes but false sharing between the size counters. The JVM treats your copy differently from the JDK class at the memory-layout level.

**How CHM tracks its size**

Every operation that changes the size (`put` of a new key, `remove`) calls `addCount()`. When there's no contention it does a CAS on a single `baseCount` field. Once threads start colliding there, it switches to an array of `CounterCell` objects, each holding one `volatile long value`. Each thread picks a cell using its `ThreadLocalRandom` probe, so different threads update different cells and don't conflict.

**Why the copy loses that benefit**

`CounterCell` is declared like this:
```java
@jdk.internal.vm.annotation.Contended static final class CounterCell { volatile long value; ... }
```
`@Contended` tells HotSpot to pad the object with about 128 bytes, so each cell sits on its own CPU cache line. HotSpot only applies that padding to JDK classes loaded by the boot or platform class loader. For any other class, like `switchx.research.ConcurrentHashMap` loaded from your classpath, it silently ignores the annotation unless the JVM runs with `-XX:-RestrictContended`.

Without the padding, a `CounterCell` is about 24 bytes. The cells are allocated one after another, so two or three of them end up on the same 64-byte cache line. Thread A updates cell 0 and thread B updates cell 1. Logically they don't conflict, but physically they share a cache line, so every CAS by one core invalidates that line on the other cores. The line keeps bouncing between cores ("cache-line ping-pong"), and every size-changing write pays for that.

**How the measurements fit this**

| Benchmark | Touches `addCount`? | switchx vs jdk |
|---|---|---|
| `get` (readers in mixed workload) | no | about the same |
| `merge` on existing hot keys | no (size doesn't change) | about the same |
| remove + put, 8 threads | yes | **−34%** |
| writers in read-heavy mix (the 27%) | yes | **−27%** |
| same two, run with `-XX:-RestrictContended` | yes | **+12% / +19%** |

The slowdown shows up only on paths that change the size. It disappears when the only thing that changes is the padding being turned back on. Your actual code changes, the inlined `Helpers` and the `SharedSecrets` probe access, would cost the same with or without that flag, so they aren't the cause. The JIT inlines the probe call through the `static final` field down to roughly the same field read the JDK does.

These are smoke-run numbers (2 × 300 ms iterations), so the exact percentages are rough. A full run, `./bench.sh WriteBenchmark MixedBenchmark`, would firm them up.

**Ways to fix it**
1. **Run with `-XX:-RestrictContended`.** No code change, but every deployment needs the flag, and it enables `@Contended` for all classes.
2. **Pad `CounterCell` by hand, through class inheritance** (the technique the Disruptor and JCTools use):
   ```java
   abstract static class CounterCellPadL { long p00,p01,p02,p03,p04,p05,p06,p07,p08,p09,p10,p11,p12,p13,p14,p15; }
   abstract static class CounterCellValue extends CounterCellPadL { volatile long value; }
   static final class CounterCell extends CounterCellValue { long q00,q01,q02,q03,q04,q05,q06,q07,q08,q09,q10,q11,q12,q13,q14,q15; }
   ```
   HotSpot lays out superclass fields before subclass fields, so this padding stays in place, unlike padding fields declared in one class, which the JVM may reorder. The `CELLVALUE` offset lookup must then point at the field in `CounterCellValue`.

I'd go with option 2: it removes the dependency on a JVM flag, and the benchmarks can confirm it matches the JDK map. Want me to implement it and run the write and mixed benchmarks?

---

## 3. Commit, apply the padding fix, benchmark

> **User:** first commit current changes then apply option 2 and run benchmarks without committing anything

*Created branch `perf-benchmarks` (was on `master`) and committed `4d7760c`. Replaced the `@Contended` `CounterCell` with the three-class hierarchy `CounterCellPadding` → `CounterCellValue` → `CounterCell` and changed `CELLVALUE` to `U.objectFieldOffset(CounterCellValue.class, "value")`. Verified the layout with a small `Unsafe` program: leading padding at offsets 16–144, `value` at 144, trailing padding 152–280 — 128 bytes on each side. Started the full suite in the background.*

**Assistant:**

I've committed your earlier changes, added manual padding to `CounterCell`, and started the full benchmark suite. The results aren't in yet; the run takes about an hour, and I'll be notified when it finishes.

**1. Commit:** `4d7760c` is on a new branch, `perf-benchmarks`, because you were on `master`. It contains your `ConcurrentHashMap` changes, the `pom.xml` changes and the benchmark suite. `master` is unchanged and nothing was pushed.

**2. Manual padding (not committed)** in `src/main/java/switchx/research/ConcurrentHashMap.java`:
- `CounterCell` now inherits from `CounterCellValue`, which holds `volatile long value` and inherits from `CounterCellPadding`. 128 bytes of padding sit before `value` and 128 bytes after it, the same width `@Contended` uses.
- I removed the `@Contended` annotation and added a comment explaining why the padding exists.
- `CELLVALUE` now reads the field offset from `CounterCellValue.class`, since the field is declared there.
- I checked the layout the JVM actually produced: `value` is at offset 144, with 128 bytes of padding on each side.

**3. Benchmarks:** the full suite is running in the background. The table will have three columns:
- the JDK map;
- switchx with the manual padding, which should now be close to the JDK on `putRemoveConcurrent` and the mixed-workload writers, where it was 27–34% slower before;
- switchx with `-XX:-RestrictContended`, which should now roughly match the second column, since the manual padding should do the same job as the annotation.

When it finishes I'll send you the comparison table.

---

## 4. Progress check

> **User:** how is the benchmark progressing?

*Checked the log: 75 of 138 runs done after 27 minutes, no errors; extracted the already-finished write and mixed results.*

**Assistant:**

The run is on track with no errors. It has been going 27 minutes and has finished 75 of 138 benchmark runs. The first pass (JDK vs switchx) is 82% done, with JMH estimating about 6 minutes left. After that comes the `-XX:-RestrictContended` pass, about 15 minutes, so the final table should be ready in roughly 20 minutes.

From the early results, the padding fix has removed the slowdown. These are full-length measurements (2 forks × 5 iterations).

| Benchmark (8 threads unless noted) | size | jdk (ops/µs) | switchx, padded (ops/µs) | delta |
|---|---|---|---|---|
| **`putRemoveConcurrent`** | 1K | 46.5 ± 0.5 | 50.6 ± 0.3 | **+9%** (was −34% before padding) |
| | 1M | 25.9 ± 0.6 | 26.8 ± 1.1 | ~ same |
| `putRemove` (1 thread) | 1K | 18.9 | 20.1 | +6% |
| | 1M | 8.2 | 7.9 | −4% (borderline) |
| `writeHeavy` (2 readers / 6 writers) | 1K | 132.4 | 136.6 | +3% |
| | 1M | 33.7 | 34.6 | ~ same |
| `readHeavy` (6 readers / 2 writers) | 1K | 390 | 402 ± 55 | ~ same |
| `sizeWhileWriting` | both | ≈ 47.6 / 50 | ≈ 47.6 / 49.7 | same |
| `putOverwriteConcurrent` | 1K | 79.5 | 87.1 | +10% |
| `putIfAbsentHitConcurrent` | 1K | 347 | 510 | **+47%** |

On the size-changing paths that were 27–34% slower, switchx with manual padding now matches or slightly beats the JDK map. That fits the explanation: the regression was false sharing between counter cells, not your code changes.

The +47% on `putIfAbsentHitConcurrent` doesn't come from the padding fix, because that path never touches the counter cells. It's probably a difference in how the JIT compiles the copy compared with the JDK class, not a real algorithmic gain. I'll look at it once the run finishes, and won't read much into it until then.

---

## 5. Full results after the padding fix

*Background run completed (exit 0). Results: `target/jmh-results/comparison-20261123-135217.csv`.*

**Assistant:**

The full run has finished. With the manual padding, your map now performs about the same as the JDK's ConcurrentHashMap, and the 27–34% slowdown on concurrent writes is gone. The padding change is still uncommitted, as you asked.

**Before and after padding** (size 1000, 8 threads, operations per microsecond):

| Benchmark | jdk | switchx before padding (smoke run) | switchx with padding | switchx with JVM flag |
|---|---|---|---|---|
| `putRemoveConcurrent` | 46.5 | −34% | 50.6 (**+8.8%**) | 50.5 (+8.5%) |
| `readHeavy` writers | 14.2 | −27% | 14.7 (+3%, within noise) | 15.0 (+6%, within noise) |
| `writeHeavy` writers | 36.0 | — | 38.2 (+6.2%) | 38.3 (+6.3%) |

"With JVM flag" is the third column of the run: switchx run with `-XX:-RestrictContended`, so the JVM applies its own padding. The manual padding and the flag give the same numbers on these paths.

**The rest of the suite** (58 rows, 2 forks × 5 iterations each):
- **Reads, `get`/`containsKey`, `compute`/`merge`, mixed workloads, `size()`, parallel reduce:** the same as the JDK; almost every difference is within the error margin.
- **Some write paths look faster in your copy:** `putIfAbsentHitConcurrent` is +47% at size 1K and +9% at 1M, `putOverwriteConcurrent` is +10%, and `populate` at size 10K is +11%.
- **Iterating 1M entries is 3–6% slower** in both switchx columns. That's small, and it could be JIT luck between runs.

**I wouldn't call the copy faster.** Those gains are on paths that never touch the counter cells. My best guess, which I haven't verified, is profile pollution. The JDK itself uses `java.util.concurrent.ConcurrentHashMap` internally with many different key types, so the `key.hashCode()`/`equals()` calls inside its `putVal` see many classes and the JIT can't inline them. Your copy only ever sees `Integer` keys in the benchmark, so the JIT can inline those calls. In a real application with several key types, that advantage would probably shrink or disappear.

To test it, I could run `-prof perfasm`, or warm both maps up with mixed key types before measuring.

---

## 6. Why `putIfAbsentHitConcurrent` was 47% faster

> **User:** why is putIfAbsentHitConcurrent 47% faster?

*Inspected `putVal`'s lock-free fast path, then ran the benchmark once per map with `-XX:+UnlockDiagnosticVMOptions -XX:+PrintInlining` and compared how C2 compiled `key.hashCode()` at bytecode index 17 of `putVal`.*

**Assistant:**

The JIT logs show the cause: the JDK's `putVal` treats `key.hashCode()` as a full virtual call, while your copy inlines it. Your code is no faster; the difference is in what the JIT knows about each class.

**What the inlining logs show for `key.hashCode()` in `putVal`:**

| Map | JIT decision |
|---|---|
| switchx | `java.lang.Integer::hashCode inline (hot) … TypeProfile (116873/116873 counts) = java/lang/Integer` |
| jdk | `java.lang.Object::hashCode (intrinsic, virtual)` / `failed to inline: no static binding` |

**Why the two differ:**
- **How the JIT decides.** HotSpot records which key classes actually reach each call site. If only one class ever shows up, C2 inlines that class's method behind a cheap type check. If too many classes show up, the call site is "megamorphic" and C2 falls back to a full virtual call.
- **The JDK map is shared.** `java.util.concurrent.ConcurrentHashMap` is used throughout the JDK and by JMH: class loading, string interning, `MethodType` caches, and so on. Before the benchmark even starts, its `putVal` has seen keys of many types, so its `key.hashCode()` call site is already megamorphic.
- **Your copy is private.** Only the benchmark uses it, so its `putVal` has only ever seen `Integer` keys, and `Integer.hashCode()` becomes a single inlined field read.

**Why it amounts to 47% here:** in `putIfAbsentHitConcurrent` every call takes the lock-free fast path: hash the key, read one table slot, compare by identity, return. The whole operation costs about 16–23 ns per thread, so removing the virtual call is a large share of it. The same `putVal` path explains the smaller gains in `putOverwriteConcurrent` (+10%) and `populate` (+11%). Operations that take locks or touch counter cells do more work, so the gain is diluted there.

**What it means:** this is an artifact of the benchmark setup and not a real improvement. In a real application your map would be used with several key types, its `putVal` would become megamorphic too, and the advantage would disappear. If an application used your map only ever with one key type, the advantage would be real there, but that comes from the map being private, not from your code changes.

I can confirm this directly by feeding your map a few other key types (`String`, `Long`, …) during setup, so both maps start from similarly mixed profiles. If I'm right, the +47% should drop to roughly zero. Want me to add that as a benchmark option and run it?

---

## 7. Confirming it with profile pollution

> **User:** yes

*Added `Maps.pollute()` (runs 200K rounds of `put`/`putIfAbsent`/`get`/`containsKey`/`computeIfAbsent`/`merge`/`compute`/`replace`/`remove`/iteration with `String`, `Long`, `Double`, record and `Integer` keys on **both** map classes in every fork, enabled by `-Dbench.pollute=true`), a `--pollute` flag in `CompareRunner` and a usage line in `bench.sh`. A quick `PrintInlining` check showed switchx's `putVal` now compiles `hashCode` as a virtual call too, and throughput fell from ~510 to ~291 ops/µs. Started a polluted run of the read, write, compute, populate and mixed benchmarks in the background.*

**Assistant:**

I've added the `--pollute` option, and a quick check already supports the explanation. The full comparison is still running, so the confirmation isn't final yet.

**What I added (not committed):**
- **`Maps.pollute()`:** when the forked JVM is started with `-Dbench.pollute=true`, both map classes first run 200K rounds of mixed operations. Those cover `put`, `putIfAbsent`, `get`, `containsKey`, `computeIfAbsent`, `merge`, `compute`, `replace`, `remove` and iteration, using `String`, `Long`, `Double`, record and `Integer` keys. Every forked JVM pollutes both classes, whichever map it benchmarks, so both get identical treatment.
- **`--pollute` flag** in `CompareRunner` and `bench.sh`. The table header says whether pollution was on, and result files get a `-polluted` suffix.

**Quick check, one short run:**

| `putIfAbsentHitConcurrent`, size 1000 | `hashCode()` in `putVal` | Throughput |
|---|---|---|
| jdk | virtual call (`no static binding`) | ~347 ops/µs |
| switchx, normal run | inlined `Integer::hashCode` | ~510 ops/µs |
| switchx, polluted | virtual call (`no static binding`) | ~291 ops/µs |

Once your copy sees mixed key types, the JIT compiles it the same way as the JDK's map, and the 47% lead disappears.

---

## 8. Polluted results

*Background run completed (exit 0). Results: `target/jmh-results/comparison-20261124-095727-polluted.csv`.*

**Assistant:**

The polluted run confirms the explanation. Once both maps have seen a mix of key types, the 47% lead is gone, and overall your copy performs the same as the JDK map.

**The rows that had looked faster** (size 1000, 8 threads unless noted):

| Benchmark | Before pollution | With pollution |
|---|---|---|
| `putIfAbsentHitConcurrent` | **+47%** | +3.1%, within noise |
| `putOverwriteConcurrent` | +9.6% | +2.1%, within noise |
| `populate`, size 10K, 1 thread | +10.8% | −1.2%, within noise |
| `populatePresized`, size 10K, 1 thread | +10.5% | −6.0% |

**The padding fix still holds:** `putRemoveConcurrent` is −0.9% at 1K and +6.1% at 1M, both within noise, and the mixed-workload writers are within ±6%, all within noise.

**Across all 47 rows**, 40 are within the error margin. The other 7 are small and point in both directions:
- **switchx faster:** `getMiss` (+12% at 1M, +6% concurrent at 1K) and `getHit` (+2% at 1M).
- **switchx slower:** `populatePresized` at 10K (−6%) and `putRemove` single-threaded at 1K (−2%).

With 47 comparisons and only 2 forks each, a few rows outside the error band are expected. The `getMiss` result could also be leftover profile differences, since the JDK map has seen even more key types than my warm-up feeds your copy. If it matters to you, `-f 5` on `ReadBenchmark.getMiss` would settle it.

**Overall:**
1. The original 27–34% slowdown came from `@Contended` being ignored for non-JDK classes, which caused false sharing between counter cells. The manual padding in `CounterCell` fixes it.
2. The apparent 47% speedup was a benchmark artifact: the JIT could inline `Integer.hashCode()` in your copy but not in the shared JDK class. It disappears under realistic mixed key types.
3. Your other changes (inlined `Helpers`, probe access through `SharedSecrets`) show no measurable cost.

For future comparisons I'd suggest always running with `--pollute`, since it reflects real-world use more closely.

---

## 9. Progress check (nothing running)

> **User:** how is the benchmark progressing?

**Assistant:**

Nothing is running right now. The last benchmark, the polluted run, finished with no errors, and its results are in my previous message.

| Run | Results |
|---|---|
| Full suite, after the padding fix | `target/jmh-results/comparison-20261123-135217.csv` |
| Polluted run (read, write, compute, populate, mixed) | `target/jmh-results/comparison-20261124-095727-polluted.csv` |

Possible next runs:
- **`./bench.sh -f 5 --pollute ReadBenchmark.getMiss`** (about 5 minutes) would settle whether the +12% on `getMiss` is real or noise.
- **Making `--pollute` the default**, then re-running the full suite (about an hour), would give one clean baseline for all benchmarks.

---

## 10. Committing

> **User:** commit the changes

**Assistant:**

I committed the changes as two commits on branch `perf-benchmarks`, and there's nothing left uncommitted:

```
7764dd9 Add --pollute benchmark option for fair JIT type profiles
fc586c0 Pad CounterCell manually instead of relying on @Contended
4d7760c Make ConcurrentHashMap copy build outside java.util.concurrent; add JMH benchmarks
```

- **`fc586c0`** contains only the `CounterCell` padding fix in `ConcurrentHashMap.java`.
- **`7764dd9`** contains the `--pollute` option in `Maps.java`, `CompareRunner.java` and `bench.sh`.

Benchmark results under `target/` stay out of git because that directory is gitignored. Nothing has been pushed, and `master` still points at `98c6952`.

---

## 11. The padding classes explained

> **User:** explain in a simple terms the naunces practical principles behind the classes CounterCellPadding, CounterCellValue and CounterCell

**Assistant:**

The three classes have one job: give the `value` field a cache line to itself, so threads updating different counters don't slow each other down.

### 1. The problem: CPUs move memory in 64-byte blocks

A CPU core never reads or writes a single `long`. It loads the whole 64-byte **cache line** that contains it. When one core writes to a line, every other core's copy of that line is invalidated and has to be fetched again.

If two counters sit next to each other in memory, they share one line:

```
one 64-byte cache line
┌──────────────┬──────────────┬──────────────┐
│ cell A.value │ cell B.value │ cell C.value │
└──────────────┴──────────────┴──────────────┘
   thread 1        thread 2       thread 3
```

The threads touch different variables but the same line, so the line keeps moving between cores. This is **false sharing**: no real conflict in the code, but the hardware treats it as one. It caused the 27–34% slowdown.

### 2. The fix: surround `value` with unused space

```
[ 128 bytes of nothing ][ value ][ 128 bytes of nothing ]
```

Now no other object can sit on the same cache line as `value`. The JDK gets this from `@Contended`, but the JVM only honours that annotation for JDK classes, so the copy has to do it by hand.

### 3. Why three classes instead of one

The obvious version looks like this:

```java
class CounterCell { long p1..p16; volatile long value; long q1..q16; }
```

It isn't reliable, because **the JVM may reorder fields within a class** to pack them efficiently. The JVM does follow one rule you can rely on: **a superclass's fields always come before a subclass's fields.** Inheritance therefore fixes the order:

| Class | Holds | Position in memory |
|---|---|---|
| `CounterCellPadding` | `p00`…`p15` (16 longs = 128 bytes) | first, the leading padding |
| `CounterCellValue extends CounterCellPadding` | `volatile long value` | middle, the real data |
| `CounterCell extends CounterCellValue` | `q00`…`q15` (128 bytes) | last, the trailing padding |

The layout check confirmed it: `value` at offset 144, with exactly 128 bytes on each side.

### 4. The finer points

- **Padding on both sides.** Objects are allocated one after another. Leading padding protects `value` from the end of the previous object; trailing padding protects it from the start of the next one.
- **128 bytes, not 64.** Many Intel CPUs prefetch cache lines in pairs, which in practice makes 128 bytes behave like one unit, and some CPUs (Apple M-series, for example) use 128-byte lines. 128 is also what `@Contended` uses by default.
- **`abstract` on the first two classes.** They are never meant to exist alone; only `CounterCell` gets instantiated.
- **The padding fields are never read.** The JVM never removes fields from an object's layout, even unused ones, so the space stays reserved.
- **`CELLVALUE` has to name `CounterCellValue.class`.** `Unsafe.objectFieldOffset(Class, "value")` only finds fields the given class declares itself.
- **The memory cost is negligible.** Each cell is about 280 bytes instead of about 24. The map creates at most about one cell per CPU core, and only when threads actually collide, so this is a few KB at most.
- **Why not just use the JVM flag?** `-XX:-RestrictContended` would have to be set on every deployment, and it turns on `@Contended` for every class on the classpath. The class-hierarchy padding works everywhere with no flags — the same technique the LMAX Disruptor and JCTools use.

**In one sentence:** `CounterCellPadding` and `CounterCell` reserve 128 empty bytes on each side, and `CounterCellValue` holds the real counter between them; the data is split across three classes because inheritance is the only way to force the JVM to lay the fields out in that order.

---

## 12. Global / per-entry expiry: goal and approach

> **User:** now i want to move toward adding global/per-entry expiry duration. first tell me what you think about this goal and its implementation approach

**Assistant:**

I think it's a good goal, and forking CHM is a reasonable way to do it. Almost all the effort goes into getting expiry semantics right in every corner of the map; storing an expiry time per entry is the easy part.

### Is it worth doing?

**Caffeine** already offers global and per-entry expiry (`expireAfterWrite`, `expireAfterAccess`, custom per-entry rules through its `Expiry` interface), plus removal listeners. It wraps a `ConcurrentHashMap` rather than forking it.

A fork still makes sense when you need things a wrapper can't do cleanly:
- **Atomicity.** "Is this entry expired? Then treat it as absent and insert the new value" happens inside the bin lock, in a single step.
- **No second structure.** The expiry time lives inside the node itself.
- **Your own hooks.** Expiry becomes an event source you control end to end.

If it's research or you need those properties, it's worth it. If you just need a cache with TTLs, use Caffeine.

### The approach I'd take

**1. Store a deadline per entry; a global TTL is just the default.**
- Add a `long expiresAt` to `Node`, using `System.nanoTime()`. The global duration is the default when no explicit TTL is given.
- Get the time through a pluggable `Ticker`, so tests can move time forward.
- Start with **expire-after-write**. **Expire-after-access** makes every `get()` write a timestamp, which destroys CHM's fast lock-free reads; postpone it.

**2. Expired entries must be invisible immediately, removed later.**
- **Logical expiry (required for correctness):** every read path treats an expired entry as absent.
- **Physical removal (memory):** a separate step frees the entry.

Logical expiry has to cover every entry point: `get`, `containsKey`, `containsValue`, `getOrDefault`; `putIfAbsent` (expired = absent); `replace`, `remove(k, v)`; `compute*`/`merge` (function sees `null`); iterators, spliterators, `forEach`, parallel `reduce`/`search`; `keySet`/`values`/`entrySet` views, `equals`, `hashCode`, `toString`, serialization. **`size()` becomes approximate** until expired entries are physically removed.

**3. Physical removal, cheapest first:** (1) on access, under the bin lock; (2) during resize — `transfer()` already copies every node; (3) small sweeps during writes with a moving cursor (as Redis does); (4) optionally a background sweeper for idle maps. Avoid a global priority queue of deadlines (O(log n), contended). For near-exact removal later, use a **hierarchical timer wheel** (Caffeine's approach).

**4. The details that will cause bugs:**
- Value and deadline can disagree between threads — fix the ordering (write deadline then volatile `val`; read `val` then deadline) or update both under the bin lock, and document the guarantee.
- `transfer()`, `TreeNode`/`TreeBin` conversion and `readObject` create new nodes — forgetting `expiresAt` makes entries immortal after a resize.
- Serialization: save remaining TTL, not raw `nanoTime`.
- Racing removals (sweeper vs `put`): exactly one wins; removal must check it is still the same expired node.
- **Clock cost:** `get` is ~5–15 ns, `System.nanoTime()` ~15–25 ns on Linux — could double `get`. Use a coarse cached clock (`volatile long` refreshed ~every 1 ms).
- Memory: a `long` per node takes it from about 32 to about 40 bytes; a `TimedNode` subclass avoids that but complicates every node-creation site. Accept the 8 bytes.

**5. Suggested phases:**
1. **Core:** deadline in `Node`, `Ticker`, global default plus `put(k, v, Duration)`, logical expiry everywhere, removal on access and during resize, small sweeps on writes. Tests: port the JSR-166 TCK `ConcurrentHashMap` tests plus fake-ticker expiry tests. Benchmarks: compare against the current map with TTLs disabled.
2. **Observability:** expiry and removal events, fired outside the bin lock, exactly once.
3. **Precision and policies:** timer wheel, per-entry policy `(k, v) -> Duration`, maybe expire-after-access.

**Three questions that change the design:**
1. When an entry expires, do you need an event at about that moment, or is it enough that it eventually disappears?
2. Expire-after-write only, or also expire-after-access?
3. How precise must expiry be — is ~1 ms acceptable?

---

## 13. How Oracle Coherence does expiry and `MapListener`

> **User:** before proceeding further, let us discuss the approach oracle coherence takes for slot expiry. in coherence we have maplistener interface that can capture insertion, removal and expiration events, which i want to have in my custom implementation. how coherence implement this interface.

> **Superseded in part by §16**, which checks these claims against the Coherence 26.1.0.0.0 / CE `26.1.0-0-0` source. Main correction: partitioned (distributed) caches expire entries **proactively** via a scheduled `EvictionTask`; only a standalone `LocalCache` is purely lazy.

**Assistant** (answered from memory of the Coherence API, not a fresh look at the docs; version-specific details flagged):

### 1. The API

**`ObservableMap`** (`com.tangosol.util`) adds listener registration at three levels of scope:

```java
void addMapListener(MapListener l);                                // every entry
void addMapListener(MapListener l, Object key, boolean fLite);     // one key
void addMapListener(MapListener l, Filter filter, boolean fLite);  // entries/events matching a filter
// plus the matching removeMapListener(...) overloads
```

**`MapListener`** has exactly three callbacks:

```java
void entryInserted(MapEvent evt);
void entryUpdated(MapEvent evt);
void entryDeleted(MapEvent evt);
```

**There is no `entryExpired` callback.** An expiry arrives as `entryDeleted`, marked as a special kind of delete.

**`MapEvent`** carries the source map, an event id (`ENTRY_INSERTED` / `ENTRY_UPDATED` / `ENTRY_DELETED`), the key, the old value and the new value.

Conveniences: `AbstractMapListener` (no-op defaults), `MultiplexingMapListener` (single `onMapEvent`), `MapEventFilter` (mask `E_INSERTED`, `E_UPDATED`, `E_DELETED`, `E_UPDATED_ENTERED`, `E_UPDATED_LEFT`, … around a normal filter), and **lite registration** (`fLite = true`: old/new values may be omitted).

### 2. How expiry shows up: a "synthetic" delete

`CacheEvent extends MapEvent` and adds:
- **`isSynthetic()`:** true when the cache caused the change (expiry, eviction, read-through load), not a client.
- **`isExpired()`:** added in newer releases (12.2.1.4 / 14.x, if I remember right) to distinguish expiry from other evictions.

```java
public void entryDeleted(MapEvent evt) {
    if (evt instanceof CacheEvent ce && ce.isSynthetic()) {
        // expired or evicted, not removed by a client
    }
}
```

### 3. How expiry itself works

In the local cache implementations (`LocalCache` / `OldCache`, also the backing map of partitioned caches):
- **TTL:** cache-wide default (`setExpiryDelay`), per-entry override `put(key, value, cMillis)`; `CacheMap.EXPIRY_DEFAULT` (0) = use default, `EXPIRY_NEVER` (-1) = never.
- **Each entry stores its own deadline.**
- **Expiry is lazy.** Entries are checked on access and removed if expired; bulk cleanup is triggered when an operation arrives after a "next flush time" (newer versions also have background eviction).
- **Consequence:** `entryDeleted` fires when the entry is **actually removed**, possibly well after its deadline. Coherence's documentation is explicit that expiry is not proactive — so matching Coherence does not require a timer wheel.

### 4. How listeners are stored and events delivered

- **`MapListenerSupport`** holds listeners in three groups (all entries; per key; per filter), gathers the applicable ones on each change, fires one event, and has an `isEmpty()` fast path.
- **Local maps** (`ObservableHashMap`, `LocalCache`): events are dispatched on the mutating thread, as part of the operation — simple and ordered, but a slow listener slows writers.
- **Clustered caches:** events are delivered asynchronously on the service's event dispatcher thread, order preserved per key. The `SynchronousListener` marker opts out of the queue.
- **Server-side interceptors** (unified event model, `EventInterceptor`/`EntryEvent`): pre-change events (`INSERTING`/`UPDATING`/`REMOVING`, can modify or veto) and post-change events (`INSERTED`/`UPDATED`/`REMOVED`) — a separate, more powerful layer.

### 5. What this means for the CHM fork

Copy directly:
1. Three callbacks, with expiry as a delete flagged synthetic/expired — preferably a cause enum (`EXPLICIT`, `EXPIRED`, later `EVICTED`).
2. Lazy expiry with late events; removal under the bin lock makes each expiry event **fire exactly once**.
3. Three listener scopes plus lite mode, with a single volatile "any listeners?" check on the hot path.
4. The `put(k, v, ttl)` / default TTL / never-expire convention.

The decision Coherence doesn't make for you — when, relative to the bin lock, listeners run:

| Option | Ordering | Risk |
|---|---|---|
| Call listeners **inside** the bin lock | per-key order guaranteed, simple | a slow listener stalls that bin; a listener writing back can deadlock across bins |
| Build the event inside the lock, call listeners **after** releasing it | no blocking under the lock | same-key events can be delivered out of order |
| Build the event inside the lock, **queue** it to dispatchers **chosen by key hash** | per-key order preserved, writers never block (Coherence's clustered model) | asynchronous; needs dispatcher threads and a bounded queue with backpressure |

Recommendation: option 3 by default, plus an opt-in for synchronous delivery like Coherence's `SynchronousListener`.

Open questions:
1. Are "before change" events (`INSERTING`/`UPDATING`, which can reject a change) needed, or only after-the-fact `MapListener` events?
2. Is filter-based registration needed from the start, or are all-entries and per-key enough for phase 1?
3. Is it fine for expiry events to arrive late, when the entry is actually removed, as in Coherence?

---

## 14. Session ID

> **User:** tell me this session id

**Assistant:**

This session's ID is **`f4dee967-62a4-440e-bc90-35fde1994e27`** (read from the session's scratchpad path, so very likely but not certain). Resume with `claude --resume f4dee967-62a4-440e-bc90-35fde1994e27`, or `claude --resume` and pick it from the list.

---

## 15. This transcript

> **User:** write a complete markdown transcript of our disscussions in this project in the project dir

*Wrote this file: `SESSION-TRANSCRIPT.md` in the project root (not committed).*

---

## 16. Coherence 26.1.0.0.0 (Grid and CE): expiry, verified against source

> **User:** update your information about slot expiry implementation in coherence to contain Oracle Coherence for Java Version 26.1.0.0.0 grid and ce editions

*Searched the web and fetched the 26.1.0 "What's New" page and the CE GitHub releases. The Coherence 26 announcement blog returned 403 and the `fusion-middleware/coherence/26.1` docs paths returned 404. Downloaded CE tag `26.1.0-0-0` sources (`LocalCache.java`, `CacheEvent.java`, `PartitionedCache.java`, `partitionedCache/Storage.java`) and searched them locally.*

**Versions**
- Commercial: **Oracle Coherence 26.1.0.0.0**. CE: **Coherence CE v26.1.0-0-0** (git tag `26.1.0-0-0`, commit dated Nov 10, 2026; released Nov 13 per GitHub).
- Java SE 21 minimum; Java SE 17 no longer supported. Java SE 25 is supported. Jakarta EE 11 (`jakarta.*` packages).
- Release notes describe features as "commercial Coherence 26.1.0.0.0 or the corresponding compatible Community Edition capability". Grid Edition source isn't public; everything below is from the CE source. Grid Edition presumably shares this core, but that is unverified.

**Standalone local cache (`com.tangosol.net.cache.LocalCache`): lazy, no background thread**
- Each `LocalCache.Entry` has `private volatile long m_dtExpiry`, an absolute deadline in epoch milliseconds (0 means no expiry). The cache default is `m_cExpiryDelay` / `setExpiryDelay(int)`.
- `put(k, v, cMillis)` uses `CacheMap.EXPIRY_DEFAULT = 0` (cache default) and `EXPIRY_NEVER = -1`. Every update re-runs `scheduleExpiry()`, which resets the TTL.
- Expiry index: `LongArray m_arrayExpiry` (a `SparseArray`) maps time buckets to sets of keys. Deadlines are rounded down with `lMillis &= ~0xFFL`, giving **256 ms buckets**.
- Detection and removal happen only on calling threads:
  - The read path (`getEntryInternal` → `removeIfExpired`), and iterators, which filter with `removeIfExpired`.
  - `tryEvict()`/`evict()`, triggered by put/get/containsKey/remove/size. They drain all buckets older than now, then block another flush for 256 ms (`m_lNextFlush = now + 0x100L`).
- **No thread is created.** If nobody touches the cache, expired entries (and their events) wait indefinitely.
- Inferred from the code, not documented: batch eviction tests the bucket-rounded time, so an entry can be removed up to about 255 ms *before* its exact deadline.

**Partitioned (distributed) cache: proactive, a scheduled `EvictionTask`**
- `Storage.scheduleEviction(cExpiryMillis)` schedules an `EvictionTask` on the **service's `DaemonPool`**. It runs at startup with the default expiry, and on every `put` whose TTL differs from the default. If a new deadline is sooner than the scheduled one, it cancels that task and schedules a new one.
- `EvictionTask.run()` calls `mapCCM.evict()` on the backing `LocalCache`, then `service.processChanges()` (which emits the events). It then reschedules itself for `max(EVICTION_DELAY = 250 ms, getNextExpiryTime() − now)`.
- **Result: expiry events in a distributed cache fire close to the deadline**, within the 256 ms bucket granularity and the 250 ms minimum delay, *not* lazily on the next access.

**The event an expiry produces**
- `LocalCache.Entry.discard()` dispatches `MapEvent.ENTRY_DELETED`, with the entry's value as the old value and `null` as the new value. It is created as `new CacheEvent(…, synthetic, TransformationState.TRANSFORMABLE, false, expired)` (constructor `@since 22.06`). The flags come from a thread-local key mask set in `removeEvicted`, so expiry deletes are **`isSynthetic() == true` and `isExpired() == true`**. Size-based evictions are synthetic but not expired.
- **Local cache delivery:** `dispatchEvent` is `synchronized (this)` and calls `listenerSupport.fireEvent(evt, false)`. Listeners therefore run **synchronously on the thread that triggered removal, while holding the cache monitor**, and their exceptions are logged rather than rethrown.
- **Partitioned cache:** the storage side encodes `id | EVT_SYNTHETIC | EVT_EXPIRED` into the `PartitionedCache.MapEvent` message sent to listening members, so the expired flag survives the network hop. Synthetic deletes are counted as evictions, not removes. Client-side delivery on the service's event dispatcher thread wasn't verified in the 26.1 source.

**Sliding expiry (exists in 26.1; distributed caches only)**
- `<sliding-expiry>` (default `false`) in a `distributed-scheme`'s `backing-map-scheme` makes reads extend the TTL.
- Implementation: `checkSlidingExpiry(...)` calls `entry.expire(getExpiryDelay())` when the entry was read but not changed.
- 26.1 breaking change: "`get` and `getAll` on read-through-capable or sliding-expiry caches are now treated as write-shaped operations for quorum and execution routing because they can commit replicated state." Reads stop being pure reads here, too.

**Listener machinery (`MapListenerSupport`)**: unchanged from §13. It keeps global/filter and per-key registrations, tracks standard vs lite registration per listener, uses an optimization plan (`NO_LISTENERS`, `ALL_LISTENER`, `KEY_LISTENER`, …), and fires with `collectListeners(event)` then `enrichEvent(...).dispatch(...)`. `SynchronousListener` / `MapListener.isSynchronous()` put a listener in the synchronous group. Fix COH-34044 in 26.1.0: an `InKeySetFilter` listener could miss events when another filter listener was registered on the same cache.

**What changes for the CHM fork design**
1. Matching Coherence's *distributed* behaviour means **near-deadline expiry events**, so a scheduler is needed, not only lazy removal. Coherence's recipe is simpler than a timer wheel:
   - a per-entry absolute deadline;
   - an index of 256 ms buckets, each holding a set of keys;
   - one scheduled task that drains overdue buckets and re-arms itself for the next bucket, waiting at least 250 ms between runs.
2. Coherence protects that index with one monitor. That's acceptable for `LocalCache`, which is fully synchronized, but would undo CHM's per-bin concurrency. Our version needs a concurrent index: a `ConcurrentSkipListMap<bucket, concurrent key set>`, striped indexes, or a timer wheel.
3. Coherence accepts up to about 256 ms early or late expiry. Using the same bucket size is a reasonable default, and it also suits a coarse cached clock.
4. Use the same event shape: delete + `synthetic` + `expired`. Unlike `LocalCache`, don't call listeners while holding a lock; use the per-key ordered asynchronous dispatch from §13, with an option for synchronous delivery.
5. Sliding expiry should be an explicit opt-in. Coherence itself now treats such reads as writes.

**Sources:** [CE releases](https://github.com/oracle/coherence/releases) · [26.1.0 What's New](https://docs.oracle.com/en/middleware/standalone/coherence/26.1.0/release-notes/whats-new-this-release.html) · CE source at tag `26.1.0-0-0`: `prj/coherence-core/src/main/java/com/tangosol/net/cache/{LocalCache,CacheEvent}.java`, `prj/coherence-core-components/src/main/java/com/tangosol/coherence/component/util/daemon/queueProcessor/service/grid/partitionedService/{PartitionedCache,partitionedCache/Storage}.java`, `prj/coherence-core/src/main/resources/coherence-cache-config.xsd` · [12.2.1.4 CacheEvent javadoc](https://docs.oracle.com/en/middleware/fusion-middleware/coherence/12.2.1.4/java-reference/com/tangosol/net/cache/CacheEvent.html) · [C++ Extend client releases (COH-25045, `isExpired`)](https://github.com/oracle/coherence-cpp-extend-client/releases)

---

## 17. Expiry and events design for the CHM fork

> **User:** *(pasted requirements)* local cache only (not partitioned or clustered); call out any design decision that would sacrifice CHM's advantages; fire events on writes (mainly inserts), on expiry and on explicit removal, not on reads; 256 ms deadline buckets; no threads; per-entry deadline; lazy expiry; no before-change events; refer to Redis, Hazelcast and Ignite tricks. Write a comprehensive section about the changes required to the CHM fork.

*Measured `Node` layouts on JDK 25 (an int deadline fits in existing padding: 32 B; plus an intrusive link: 40 B). Wrote the full design to `docs/expiry-design.md`.*

**Assistant:** the design is in [`docs/expiry-design.md`](docs/expiry-design.md). Summary:
- **Reads observe, writes and maintenance mutate.** `get` and traversers hide expired entries but never lock or remove them.
- **`int` deadline in ~268 ms ticks** (`nanoTime >>> 28`, always rounded up), which costs no extra memory. The index is an **intrusive hashed wheel of probe-striped Treiber stacks**: O(1), lock-free, no allocation per entry.
- **Re-file on drain** instead of moving entries when their deadlines change. Drained references are **validated by key**, so they survive `transfer` and treeify copies.
- **No threads:** a CAS-gated single drainer runs from writes (and optionally reads) with a **work budget** (Redis/Ignite style), plus `expireNow()` for user-scheduled maintenance.
- **Events:** a Coherence-shaped `MapListener` (inserted / updated / deleted, with an `EXPIRED`/`EXPLICIT` cause). By default listeners run after the bin lock is released; synchronous-under-lock delivery is an opt-in.

---

## 18. Design checked against Valkey 9.2.0 and Hazelcast 5.7.0 source

> **User:** before applying your suggested phases, read the latest source code of Valkey and Hazelcast and use it to strengthen your knowledge and the design decisions.

*Cloned Valkey tag `9.2.0` (`expire.c`, `db.c`, `server.c`, `vset.c`, `module.c`) and Hazelcast tag `v5.7.0` (sparse: `ExpirySystemImpl`, `ExpiryMetadataImpl`, `TimeStripUtil`, `ClearExpiredRecordsTask`, `MapClearExpiredRecordsTask`, `ExpirationManager`, `AbstractEvictableRecordStore`, `EventServiceImpl`, `MapEventPublisherImpl`). Updated `docs/expiry-design.md`: §2 rows rewritten from source, new §2.1, §3.1, §3.2, new §4.0, §5.2, §5.3, new §5.6, §6.1, §7.2, §7.3, §7.4, §8, §10.*

**Assistant:** the full table is in design §2.1. The main points:
- **Both systems find expired entries by walking every TTL entry.** Valkey scans a TTL-only table with a resumable cursor; Hazelcast iterates a TTL-only side CHM, 10 % / 16 per batch / 1 ms every 5 s. Their cost is proportional to the TTL population, while the wheel's is proportional to the entries due. That is now argued explicitly in §4.0, with the scan kept as a zero-memory fallback.
- **Valkey's newest TTL feature (hash fields, `vset.c`) uses time buckets** of 16 ms–8 s, rounded up. That supports the 268 ms tick choice.
- **Hazelcast moved TTL metadata out of the record** into a side map: ≈ 64 B per TTL entry, plus a second lookup on reads. Valkey stores the expiry as an optional field inside the object. Our in-node `int` beats both, and Valkey's optional field is precedent for `TimedNode`.
- **Both delete expired entries on read, but only because one thread owns the data.** Valkey's read-only replicas hide without deleting, which is our rule.
- **Adopted:**
  - a dual 1 ms / node-count drain budget, with the clock checked every 16 nodes;
  - one clock read per operation (Valkey `cmd_time_snapshot`);
  - "already-past TTL ⇒ no insert, DELETED(EXPIRED)" (Valkey `checkAlreadyExpired`);
  - a flattening per-thread queue for listeners that write, so events are never delivered recursively (Valkey post-notification jobs);
  - mode C specified like Hazelcast's `StripedExecutor`: order key = key hash, bounded queue, timed offer, dropped-event counter;
  - expiry metrics (§5.6).

---

## 19. Design checked against Caffeine 3.3.1, Ignite 2.18.0 and Netty 4.2.21 source

> **User:** for the sake of completeness, also read the latest Caffeine, Ignite and Netty `HashedWheelTimer` source and update your thinking and techniques if required.

*Sparse-cloned Caffeine `v3.3.1` (`TimerWheel`, `BoundedLocalCache`, `Pacer`), Ignite `2.18.0` (`GridCacheTtlManager`, `GridCacheSharedTtlCleanupManager`, `IgniteCacheOffheapManagerImpl`, `GridCacheMapEntry`) and Netty `netty-4.2.21.Final` (`HashedWheelTimer`). Updated `docs/expiry-design.md`: §1, §2 rows, new §2.2, §3.3, §4 (retitled), §4.0, §4.1 (rewritten), §4.2, §4.3, §4.4, §5.2, §5.3, §5.4, §5.5, §7.3, §8, §9, §10.*

**Assistant:** one structural change and several refinements (design §2.2):
- **Structural: the Netty/Caffeine split.** Both keep the timer wheel **single-owner**, as plain lists with no atomics, and give writers only a lock-free hand-off. The design now uses S padded **intake** stacks for the whole map, plus a **drainer-owned** wheel. Writers still pay one CAS. Index memory falls from up to ~16 MB of padded per-slot stripes to ~24 KB. A drainer-to-writer race on dropping a node is closed by a "clear, then re-check" rule.
- **Corrections to earlier claims:**
  - Netty does not re-file; it uses immutable deadlines plus `remainingRounds`. Re-file on drain is **Caffeine's** technique.
  - Ignite's main index is the off-heap **B+tree** `PendingEntriesTree`, with remove+insert on every TTL update. The skip list is only for near caches.
- **Validate-by-key is standard practice:** Caffeine `evictEntry` and Ignite `onTtlExpired` both re-check under a lock. Caffeine can compare node identity only because its node is CHM's *value*; as a fork, we must match by key.
- **Adopted:**
  - a node budget of 1024 (Caffeine/Ignite use 1000), plus a "smooth" preset based on Ignite's per-operation batch of 5;
  - Caffeine's read rules: an expired hit drains, a miss drains only if `drainStatus == REQUIRED`;
  - `nextExpiryDelay()` plus an optional user-supplied `ExpiryScheduler`, paced like Caffeine's `Pacer` with ~1 s coalescing. Idle maps now get timely EXPIRED events without the map owning a thread;
  - a hierarchical-wheel layout in ticks for phase 3.

---

## 20. Coherence's role, never-expiring entries, event threads, relaxed requirements, CacheFactory

> **User:** in your summary you refer less to Oracle Coherence 26, why? How do you want to represent never-expiring entries in a map with expiring entries? For event triggering you can use a thread other than the caller thread if performance will be better. Do you want to take design decisions that could give better performance but that my requirements prevent? Also, I want a CacheFactory-like class to create several independent caches in one app.

*Updated `docs/expiry-design.md`: R5 amended and R9 added; new §3.4 (never-expiring entries), §7.5 (mode D: factory-owned event threads), §11 (`CacheFactory`), §12 (options blocked by the requirements). Checked Coherence `LocalCache.getCurrentTimeMillis` / `setOptimizeGetTime` in the CE 26.1 source.*

**Assistant:**
- **Coherence is underweighted in the summary only.** It supplies the event model, the 256 ms buckets, the lazy gated flush, the no-thread local cache, `size()` → evict, and now `CacheFactory`. Its single-monitor internals are what we must avoid.
- **"Never" = `deadline == 0`.** Such an entry is never indexed and never makes a read touch the clock.
- **Event threads help only for slow listeners.** The new mode D uses dispatcher threads shared per factory, per-key ordering, batching and park-aware wake-ups. Mode B stays the default.
- **Proposed:** one optional factory "timekeeper" thread for a cached clock (the largest gain) plus cleanup every tick. **Needs the user's decision.**

---

## 21. Timekeeper approved; remaining decisions

> **User:** yes, allow the timekeeper thread. Do you have any other open design decisions I should confirm?

*Updated `docs/expiry-design.md`: R5 marked decided, §12 rewritten with the settled design (§12.1), visibility note in §5.5, benchmark 2 and phase 1 updated, new §13 listing open decisions D1–D15.*

**Assistant:**
- **Correction found while specifying it:** a "+1 tick margin" on deadlines computed from the cached clock is unsafe if the timekeeper stalls longer than a tick, because entries could then expire *early*. So **writes keep the real clock and only reads use the cached tick.** A stall can only make expiry late.
- Callers now do cleanup only as a fallback. Open decisions D1–D15 are listed in design §13, each with a recommendation.

---

## 22. Executing the transcript: decisions D1–D15

> **User:** read session transcript SESSION-TRANSCRIPT.md and execute it

*Read this file and `docs/expiry-design.md`. Asked the user to confirm decisions D1–D15; the user rejected the question dialog to answer in text.*

> **User:**
> D2 --> a, no need for Coherence semantics
> D4 --> a
> D6 --> 3 options, the first is the default: no event at all, one DELETED per entry, one "cleared" callback
> D8 --> Reject the incoming items and raise rejectItem event
> D1, D3, D5, D7, D9, D10, D11, D12, D13, D14, D15 --> Recommendation

*(Sent three times.) Recorded the decisions in design §13 and updated §5.6, §6.1 and §7.1–7.5: D6 = `ClearEvents.NONE | PER_ENTRY | CLEARED` (default `NONE`); D8 = reject the event, call `rejectItem` on the writer, count it in `rejectedEvents` (no `BLOCK`, no silent drop). Created branch `expiry-events` (D15) and started phase 1.*

---

## 23. Phase 1: per-entry expiry core

> **User:** continue phase 1

*Implemented phase 1 in `ConcurrentHashMap.java` plus `Ticker` and `ExpiryStats` (design §10.1): int deadline ticks of 2²⁸ ns (rounded up, never early; 0 = never), TTL overloads of `put`/`putIfAbsent`/`replace`, `getTtl`/`setTtl`, `EXPIRY_NEVER`/`KEEP_TTL`, reads hide expired entries, writes under the bin lock treat them as absent and reuse the node, padded intake stacks feeding a drainer-owned 4096-slot wheel, gated drain with a dual budget (1024 nodes, 1 ms), `expireNow`, `nextExpiryDelay`, serialization of remaining TTLs. Tests: `ExpiryTest` (26) and `DifferentialTest` (300 K random operations against the JDK map).*

**Problems found and fixed on the way:**
- An earlier "compiles cleanly" report was wrong: a grep filter hid a `JAVA_HOME` error, because `/opt/java/jdk-25.0.5.0.3` no longer exists. Switched to `/usr/lib/jvm/java-25-openjdk`.
- A drain started inside a `compute` on the same thread corrupted the bin: fixed with a `holdsLock` guard and re-filing (the regression test fails without the guard).
- Entries left overdue by a budget-limited drain waited a whole wheel revolution: fixed with an overdue list.

> **User:** how is the benchmark progressing?

*(Asked several times while benchmark 1, TTLs unused vs the JDK map, ran.)*

**Assistant:** first results: `containsKey` −5.0 %, `putRemove` −8.5 %. Proposed investigating with `-XX:+PrintInlining`.

> **User:** yes, investigate with PrintInlining and fix it

*Found: `beginWrite` (126 B) and `afterWrite` (48 B) not inlined; `putVal`/`replaceNode` grew from ~435 to ~690 bytecodes; `get` paid a volatile load of `deadline`. Fixed with a plain `deadline` field (volatile store before `val` on writes), tiny always-inlined guards, and untimed fast paths that run the unmodified JDK code while no TTL is in use (backing out to the timed path if they meet a node with a deadline).*

**Assistant:** after the fixes `putRemove` −4.8 %, `containsKey` −5.3 %, `getHit` −1.1 % (noise). The remaining write gap is the +8 B per node (40 vs 32 B/op, D3); `TimedNode` would remove it.

---

## 24. Phase 1 accepted and committed

> **User:** accept it, commit phase 1

*Recorded the acceptance in design §10.1 (2026-11-26). Committed `282f5c2`.*

---

## 25. Phase 2, step 1: events in the map

> **User:** start phase 2

*Implemented `MapListener`, `MapEvent` (`Cause.EXPLICIT/EXPIRED`, lite events), `Delivery` (B `SYNC_AFTER_LOCK` default, A `SYNC_UNDER_LOCK`, D `ASYNC` reserved), `ClearEvents`, and `addMapListener`/`addKeyListener`/`remove…`/`setClearEvents` on the map (design §10.2). At most two events per write (DELETED(EXPIRED), then the write's own); mode B delivered after the lock with per-thread flattening; mode A fired under the lock, before any change of the bin's head node.*

**Bug found by the new replay test:** a mode-A event could be reordered when a write changed the bin head (the bin lock *is* the head node, so another thread could lock the new head and report first). Fixed with `unlinkHead` and by locking a new node before CASing it into an empty bin; the replay test fails 4 runs out of 5 without the fix. `EventTest` (17). Benchmark without listeners: `putRemove` −2.2 % (noise), `containsKey` −4.6 %, `getHit` +1.9 %.

---

## 26. Phase 2, step 2: CacheFactory and the timekeeper

> **User:** yes, commit step 1 and start step 2

*Committed `a9c6947`. Implemented `Cache`, `CacheConfig`, `FactoryConfig`, `CacheStats`, `CacheFactory` (`getDefault`, `create`, `getCache` with conflict check, wildcard schemes, `destroyCache`, `close`, `runTimekeeper`) and `MapListener.cacheDestroyed` (design §10.3). A cache is a package-private subclass of the map, not a wrapper. One timekeeper thread per factory (modes `THREAD`/`MANUAL`/`OFF`), started on the first TTL write: it publishes a cached tick every ~34 ms for reads and drains every cache round-robin at each tick boundary; callers drain only when 2+ ticks behind (D9). `FactoryTest` (18), including a 2-second race of 4 writers against the real timekeeper checked by a mode-A replay model.*

---

## 27. Phase 2, step 3: mode D

> **User:** commit step 2 and start step 3

*Committed `b7569be`. Implemented `EventDispatcher` (design §10.4): T dispatcher threads per factory (default `min(4, NCPU/2)`), shared by all caches, started on the first `ASYNC` registration; one bounded MPSC array queue per thread (one CAS per enqueue, inheritance-padded indexes); lane = hash(cache seed, key). Events are enqueued in the under-lock hook, so one key's events are queued in lock order; the wake-up runs after the lock and only if the thread is parked. Full queue (D8): rejected, counted in `CacheStats.rejectedEvents`, `rejectItem` called on the writer outside the lock. Added `FactoryConfig.eventThreads`/`eventQueueCapacity` and `CacheFactory.flushEvents`. `AsyncEventTest` (14).*

**Assistant (summary):**
- 78 tests pass, 5 full runs in a row.
- The race test (4 writers, real timekeeper, replay through a mode-D listener) fails 3 runs out of 3 when the enqueue is moved after the lock, so it catches per-key reordering.
- Choices to confirm: `destroyCache` waits up to 5 s for queued events before `cacheDestroyed`; `entriesCleared` runs on the clearing thread, unordered with queued events; events queued before `removeMapListener` may still arrive.
- Not done: `entriesExpired(List)` batching, mode C, measuring the B/D crossover.

---

## 28. destroyCacheNow; step 3 committed

> **User:** add destroyCacheNow method that kills cache immediately. commit step 3. wait till i tell you what the next step

*Added `CacheFactory.destroyCacheNow(name)`: marks the map so dispatchers discard its queued events, clears it without events, calls `cacheDestroyed` at once on the calling thread and never waits; a listener call already running is not interrupted. Test `destroyCacheNowDiscardsQueuedEventsAndDoesNotWait`. 79 tests pass, 3 runs. Committed `996c0ce` (step 3 plus `destroyCacheNow`).*

---

## 29. Transcript and bench.sh updated

> **User:** update session transacript and bench.sh

*Updated this file (header, §22–30, appendix). `bench.sh`: restored the executable bit and replaced the hard-coded `/opt/java/jdk-25.0.5.0.3` with detection (`JAVA_HOME_25`, else `/usr/lib/jvm/java-25-openjdk`, `/usr/lib/jvm/java-25`, `/opt/java/jdk-25.0.5.0.3`); it fails with a clear message if no JDK 25 is found. Both committed afterwards.*

---

## 30. How to build and test now

```
export JAVA_HOME=/usr/lib/jvm/java-25-openjdk PATH=/usr/lib/jvm/java-25-openjdk/bin:$PATH
mvn -q test                    # 80 tests: ExpiryTest 26, DifferentialTest 3, EventTest 17, FactoryTest 19, AsyncEventTest 15 (79 before §33)
./bench.sh --quick --pollute   # JDK 25 is found automatically
```

---

## 31. Renaming the main class

> **User:** what name you suggest to the main class

**Assistant:** **`ObservableConcurrentHashMap`**: it ends the simple-name clash with `java.util.concurrent.ConcurrentHashMap` (the tests already had to qualify the JDK class), keeps the lineage visible (it keeps the JDK map's behaviour), and names what the fork adds, matching the project name `observable-map`. Alternatives: `ExpiringObservableMap` (drops the link to CHM), `CacheMap` (confusable with `Cache`, suggests size eviction, which D14 excludes).

> **User:** rename it to ObservableConcurrentHashMap and commit

*Renamed the class and file (`git mv`) and every reference in `switchx.research` (main and tests), the benchmark harness (`Maps`, `IterationBenchmark`, including the implementation sanity check), `bench.sh`, the pom comment and the design doc. References to the JDK class were left alone. Clean build: 79 tests pass; a short `ReadBenchmark.getHit` run confirms the benchmark harness accepts the renamed class. Sections above keep the old name where they describe history. Committed `04cceda`.*

---

## 32. Code review

> **User:** review the current work done until here, is there any need to refactor the code. only tell me do not change anything

**Assistant (no changes made):** no refactor needed before continuing. Recommended: (1) a small `ObservableMap` interface so listener callbacks do not expose the implementation class; (2) `close()` flushing once instead of up to 5 s per cache; (3) one helper for the duplicated drain-claim code; (4) replace an empty-statement branch in `EventDispatcher.run`; (5) one helper for the duplicated mode switch in `ListenerSupport`; (6) precompute merged per-key registration arrays (only if per-key listeners become common); (7) shared test helpers (`ManualTicker` ×4, `Recorder` ×2); (8) optional: move the wheel into its own class, worth it only for merging future JDK changes. Leave as is: the untimed/timed write-path copies, the compute-family structure, `WriteOp` as the queue item, plain factory fields.

---

## 33. Refactoring 1–5 and 7

> **User:** do 1 to 5 and 7, then commit

*Added public `ObservableMap` (implemented by the map, extended by `Cache`; `MapEvent.getSource()`, `entriesCleared`, `cacheDestroyed` now use it); `close()` flushes once; `claimAndDrain` helper; `EventDispatcher.deliver(op)`; `ListenerSupport` mode bits helper; shared test `ManualTicker` and `Recorder`; new test `listenersSeeTheCacheThroughObservableMap`. Design §10.5. 80 tests pass, 3 runs. Committed `cefd9d6`.*

---

## 34. Transcript updated

> **User:** update session transcript

*Updated this file: header (sessions §22–34, the rename, the three newer commits), §30 (80 tests), commit hashes in §31 and §33, this section, and the appendix. Committed afterwards.*

---

## 35. Comparing with Caffeine and Coherence CE 26

> **User:** i want to compare the added features upon CHM peformance with their counterparts in Caffeine and oracle coherence ce 26

*Checked Maven Central: Caffeine 3.3.1 and Coherence CE `26.1.0-0-0` (the version studied in §16). Inspected their APIs with `javap`: Coherence `LocalCache` extends `SafeHashMap` (lock-free reads, writes synchronized on the cache), `put(k, v, millis)`, `DEFAULT_UNITS = Integer.MAX_VALUE` (unlimited); Caffeine `Policy.VarExpiration.put(k, v, d, unit)`, removal/eviction listeners only (no insert events). Asked the user for scope.*

> **User (answers):** all four feature groups (TTL read/write cost, expiry churn, listener cost, memory per entry); quick run first; results in the terminal plus files.

*Added test-scope dependencies and benchmark code in `src/test/java/switchx/research/bench`: `CacheAdapters` (one interface over jdk / ocm / ocmCache / caffeine / coherence), `CacheTtlBenchmark`, `CacheListenerBenchmark`, `CacheCompareRunner` (pivot table), `CacheChurnRunner` (one JVM per variant; live entries sampled without triggering maintenance; `--rate` pacing), `CacheFootprintRunner` (serial GC, one JVM per variant); `bench.sh --caches | --churn | --footprint`.*

**Found while running:**
- Unthrottled churn: our expiry cannot keep up with 4 writers at ~7 M inserts/s (one drainer, 1 024 entries per drain, no writer backpressure). The backlog grows until the 2 GB heap is full. Added `--rate` so live/ideal can be compared at realistic rates.
- Benchmark bug: Caffeine does not report a replacement by the identical value object, so `putUpdate_4t` listener rows measured nothing for Caffeine. Fixed (fresh value per write) and rerun.
- Runner bug: the per-entry "ideal" used the 1 s base TTL instead of the 1.49 s mean. Corrected in the report and in the runner.

**Results** (design §10.6):
- Reads of TTL entries: a factory cache is about 4.4× Caffeine.
- Per-entry TTL writes: 1.7–2.3× Caffeine. Coherence `LocalCache` is far behind under concurrency (cache-wide write monitor).
- Our mode B listener is slower than mode A and 1.6–1.8× slower than Caffeine's same-thread listener.
- Churn at 1–3 M/s: bounded (1.2–1.4× ideal).
- Memory: +8 B per entry vs the JDK map; Caffeine +40 B and Coherence +79 B with expiry.

---

## 36. Results committed; next: bound the expiry backlog, cheaper mode B

> **User:** update docs, commit the benchmarks and results then do next step 1 & 2

*Copied the quick-pass result files to `docs/bench-results/2026-11-26-cache-comparison-quick/` (with a README; `target/` is not tracked), updated this file, and committed the benchmarks and results. Then started step 1 (keep the expiry backlog bounded under unthrottled inserts) and step 2 (make mode-B delivery cheaper).*

---

## 37. Shared expiry and cheaper mode B

*Committed the benchmarks and results (`506b477`). Then:*

**Step 1, expiry backlog (design §10.7):**
- The drainer's walk now hands due nodes off in batches of 64 to a lock-free stack.
- Every timed write that finds pending batches expires one (`helpExpire`).
- New test `sharedExpiryRemovesEveryKeyExactlyOnce`.
- Unthrottled churn: 8.8–9.4 M inserts/s sustained over 30 s, mean live ≈ 1.5–1.6× ideal (before: unbounded growth, then GC collapse to 0.37 M/s).

**Step 2, mode B (design §10.7):**
- One reusable per-thread state object replaces `ThreadLocal.set/remove` plus an `ArrayDeque` per write.
- `putRemove` 7.8 → 13.1 (1 thread) and 17.1 → 32.5 (4 threads), `putUpdate` 33 → 43.8 ops/µs, now level with mode A and with Caffeine's same-thread listener.

81 tests pass, 3 runs. TTL write throughput is unchanged. Results in `docs/bench-results/2026-11-26-after-fixes/`. Committed afterwards.

## 38. Standard suite with four implementations, complete long run, index-compaction fix

*"commit changes. in your tables, add this legend that big/small numbers is better. add standard performance/throughtput tests to compare original CHM against our version, Caffeine & coherence ce 26. then do complete long run."*

Steps 1 and 2 committed (`3c031a1`). Then:
- **Legends** on every runner table and design-doc table: ops/µs, M/s: higher is better; µs/op, ms/op, bytes, live entries and max/ideal: lower is better.
- **Standard suite with four implementations:**
  - Read, Write, Compute, Mixed and Populate take `impl` ∈ {jdk, switchx, caffeine, coherence}. Caffeine is its unbounded cache via `asMap()`; Coherence is `LocalCache` behind a thin `ConcurrentMap` adapter (`CoherenceMap`). Iteration stays jdk/switchx only.
  - `CompareRunner` prints one column per implementation, each with its Δ vs jdk.
  - Its default pattern now excludes the Cache* benchmarks, which the long run had also run there by mistake.
- **Long run** (about 4 h 20 min): standard suite, cache suite, churn at 1 M/s, 3 M/s and unthrottled, and memory per entry. Results and interpretation: design §10.8, `docs/bench-results/2026-11-26-long-run/`.

*"how is the benchmark progressing?"*
- `Ttl.putRemove` (`ocm:perEntry`, 1 h TTL) had run out of heap and its forked JVM hung for 35 minutes.
- I killed that fork and started a watchdog for any further stuck forks. It never fired.
- Cause: removal never unlinks a node from the expiry wheel, so removed entries stayed referenced until their deadline (removal rate × TTL).

*"ok, fix the leak after the run finishes"*
- **Index compaction** (design §5.7): the drainer counts the nodes in the wheel. When the count exceeds 2 × size + max(slots, 4096), it sweeps all slots in budgeted steps. It drops nodes whose key is absent, or whose key maps to another node that is indexed itself or has no deadline. It keeps the originals that stand in for unindexed transfer/treeify copies. O(1) amortized per removal.
- **Two new tests (83 in total):**
  - Both fail with compaction disabled.
  - The stand-in test first passed even when stand-ins were dropped: sequential Integer keys put one node in each bin, so `transfer` moves nodes instead of copying them. With scrambled keys the test catches it (4 282 of 5 000 expired).
- **Rerun of `Ttl.putRemove`, 3 forks, no OOM:**
  - ocm 7.2 / 5.7, ocmCache 7.7 / 7.4, Caffeine 6.0 / 5.9, Coherence 4.1 / 3.2 ops/µs (default / per-entry TTL).
  - The leak was not the main cause of the TTL-vs-no-TTL gap (24 ops/µs without TTL).

Main long-run findings (§10.8):
- **Standard suite:** ours within error of the JDK map on most rows. Caffeine's unbounded map is 20–52 % slower on writes but faster on `putIfAbsent` and `computeIfAbsent` hits (lock-free pre-check). Coherence is 36–98 % slower.
- **Timed reads:** factory caches 4.5× Caffeine.
- **Unthrottled churn:** 8.3–9.6 M/s, 2–3× Caffeine.
- **Memory:** +8 B/entry vs +40 (Caffeine) and +79 (Coherence).
- **Behind Caffeine:** async listeners (1.4–2.1×). Unexplained: `reduceValuesSequential` at 1 K (−28 %).

## 39. Plain-language summary; everything committed

*"add a section to the end of design document to explain in simple terms and clearly what done and the rational behind it. update session transcript. commit everything"*

- **New design §14, "In plain words: what was done and why":**
  - the goal and the one rule behind every decision (no locks on reads, no shared locks on writes, no cost for unused features);
  - the eight building blocks with the reason for each: per-entry deadline, hide-don't-remove reads, inbox stacks plus a single-owner timer wheel, key-validated hints, bounded caller-thread cleanup with shared expiry, index compaction, listener modes A/B/D, `CacheFactory` with the timekeeper;
  - a comparison table against Caffeine and Coherence, with "higher / lower is better" on each row;
  - where we are behind;
  - what was left out on purpose, and why.
- **Committed everything from §38 and §39** (one commit): index-compaction fix and tests, four-implementation standard suite, legends, runner pattern fix, long-run results, design doc and transcript.

## 40. Mode D profiled against Caffeine's async listener

*"profile mode D against Caffeine's async listener"*

No async-profiler or perf on the machine; I used JMH `-prof gc`, JFR (1 ms sampling), temporary park/unpark counters in `EventDispatcher`, and a small timing program (removed afterwards). Details: design §10.9.

**Findings:**
- **Allocation:** no difference (248 against 224 B/op).
- **Events delivered:** the long-run logs showed the 1-writer case already level per delivered event (we send 2 events per `putRemove`, Caffeine 1). With 4 writers, our bounded queues rejected 4–6 %.
- **Unpark storms:** 0.51 unparks per event with 1 writer, 7–25× more unparks than parks, because every write saw `parked` still set. The machine turned out to be a VMware guest, where each wake costs an inter-processor interrupt.
- **False sharing:** `parked` shared a cache line with the consumer's per-event counters, and every offer read `consumerIndex`.
- **Thread count:** more dispatcher threads made 1 writer slower (more idle lanes parking).

**Fixes:**
- one unpark per park (CAS on `parked`);
- `parked` on its own cache line, plus a cached producer limit;
- spin, then 16 yields, then park;
- a release store for `deliveredIndex`.

**Result** (3 forks, ops/µs, higher is better):
- `putRemove`, 1 writer: 1.97 → 3.92 (Caffeine 3.75).
- `putRemove`, 4 writers: 6.77 → 8.02 (Caffeine 11.53).
- `putUpdate`, 4 writers: 14.13 → 15.43 (Caffeine 15.19).

Level at equal events per op. The rest of the gap is our second event, and 5–15 % rejections when 4 writers saturate the 4 vCPUs (Caffeine's queue is unbounded).

**Also:**
- 83 tests pass; `AsyncEventTest` passed 3 runs in a row.
- The benchmark adapter accepts `-Dbench.eventThreads=N`.
- Results: `docs/bench-results/2026-11-26-mode-d-profile/`.
- Committed.

## 41. `reduceValuesSequential` at 1 K profiled

*"profile reduceValuesSequential at 1K"*

**Reproduced:** 6.51 against 5.03 µs/op (−23 %, tight error); at 1 M only −1 %.

**Ruled out:**
- a fixed cost per call;
- allocation;
- inlining (`PrintInlining`: `advance` is inlined for both maps).

**Variants of `BulkTask.advance`:**
- no expiry check: 5.01 (JDK level), so the check is the whole cost;
- `expiryTick == 0 ||` inside the loop: 5.57;
- two loop copies chosen per call (JDK loop when the snapshot tick is 0): **5.44 (−8 %)**;
- `final expiryTick`: no change.

**Applied** the two-loop split to `BulkTask` and `Traverser`. Iteration suite at 1 K: reduce −23 % → −8 %, `iterateValues` −3 %, `iterateEntrySet` and `forEach` slightly ahead (likely code layout). At 1 M: −5 to −13 % remains on full iteration, which is the 40 vs 32 B node (memory traffic).

**Test gap found:** the old traversal test drained (via `keySet().size()`) before its bulk checks, so they never saw an expired entry. New test `bulkOperationsHideExpiredEntriesBeforeTheyAreRemoved` asserts the expired entries are still present first. It catches both mutants (either `advance` always on the JDK loop). 84 tests pass.

Design §10.10; results in `docs/bench-results/2026-11-26-reduce-profile/`. Committed.

## 42. Lock-free pre-check for `putIfAbsent` and `computeIfAbsent` hits

*"add lock-free pre-check for putIfAbsent and computeIfAbsent hits"*

**First attempt:** search the whole bin lock-free in place of the JDK's first-node check.
- `computeIfAbsent` hits +15 %, but `putIfAbsent` hits −16 % against the JDK map.
- `PrintInlining`: `putVal` (507 bytes) is too big to inline, so every hit called into it.
- Reverted.

**Chosen:** `get(key)` first in `putIfAbsent` and `computeIfAbsent`, as Caffeine does. The write path stays JDK code.
- `putIfAbsent` hit, 1 K: 447 → **816** ops/µs (+83 %, Caffeine 951).
- `putIfAbsent` hit, 1 M: +27 % (Caffeine +32 %).
- `computeIfAbsent` hit: **+21 %**, ahead of Caffeine (+7 %).
- Misses unchanged.
- Semantics unchanged: `get` hides expired entries, and a hit was never a write.

**Tests:** two new tests with colliding keys (chain and tree bin). The expiry one fails if the pre-check ignores expiry. 86 tests.

Design §10.11; results in `docs/bench-results/2026-11-26-absent-hit-precheck/`.

*"update sesssion transacript then commit everything"*: transcript and open items updated, then §42 committed.

## 43. `ochm-project` with modules `ochm` and `ochm-samples`

*"rename the project dir. to ochm-project then introduce 2 maven modules: ochm and ochm-samples. the latter should include real world samples of ochm usage"*

**Layout:**
- Directory renamed `observable-map` → `ochm-project`. The Git remote is unchanged (`.../observable-map.git`).
- Parent POM `ochm-project` (packaging `pom`): shared versions, JUnit, compiler and surefire settings (the `--add-exports` `argLine`).
- `ochm`: the old `src/` and `bench.sh`, moved with `git mv` (history kept). It no longer declares slf4j/logback, which nothing used; ochm logs through `System.Logger`, so it has no runtime dependencies.
- `ochm-samples`: depends on `ochm`.

**Samples** (`switchx.research.samples`), each a small class with a deterministic test (manual `Ticker`, `TimekeeperMode.MANUAL`):

| Sample | Problem | Shows |
|---|---|---|
| `sessions/SessionStore` | Web sessions with idle timeout and end-of-session cleanup | sliding expiry via `setTtl`, logout vs timeout from `entryDeleted`, `ASYNC` cleanup |
| `ratelimit/FixedWindowRateLimiter` | N requests per client per window | atomic `merge`, TTL drops old windows, standalone map |
| `readthrough/ProductCatalog` | Cache in front of a slow DB | `computeIfAbsent` loads once under a stampede, TTL, negative caching with a shorter TTL, invalidation |
| `dedup/IdempotentConsumer` | Exactly-once over an at-least-once broker | `putIfAbsent` claim, TTL dedup window, `KEEP_TTL`, failure releases the claim |
| `index/OrderStore` | Secondary index that never drifts | `SYNC_UNDER_LOCK` listener with per-key order, including expiry |
| `changefeed/PriceFeedPublisher` | Stream changes to subscribers | `ASYNC` per-key-ordered delivery, expiry → delisted, `rejectItem` + `resync()` re-injecting through the ordered queue |

**Bugs caught while writing the samples:**
- `ProductCatalog`: shortening the TTL of a "not found" entry on every read would keep a probed unknown SKU alive forever. Now only the loading call shortens it, and a test probes every 5 s.
- `OrderStore`: adding to the set returned by `computeIfAbsent` outside the atomic call can lose the add to a concurrent unlink. Now it adds inside `compute`.
- `PriceFeedPublisher.resync`: calling the sink directly could deliver an old price after a newer one. It now re-injects with `replace(k, p, p, KEEP_TTL)`, which goes through the ordered queue.

**Other files:**
- `Demos` (real clock, short TTLs) and `ochm-samples/run.sh`. The script builds both modules in one reactor run, so the classpath is the fresh `ochm` jar.
- `README.md` at the root and in `ochm-samples`.

**Checks:** `mvn test` from the root passes (86 ochm + 19 samples tests), the sample tests passed 12 runs in a row, `ochm/bench.sh -l` lists all benchmarks, and `run.sh` runs all six demos. The old `target/` (build output only; result files are already in `docs/bench-results/`) was deleted.

Committed.

## 44. Package `org.ochm`; benchmarks in their own module `ochm-tests-jmh`

*"change the package name to org.ochm in all modules. i suggest to move non-unit tests to their separate module for example ochm-tests-jmh"*

**Packages and coordinates:**
- `switchx.research` → `org.ochm`, `.bench` → `org.ochm.bench`, `.samples` → `org.ochm.samples`. Directories moved with `git mv`, so history is kept.
- Maven groupId `switchx.research` → `org.ochm`, to match.

**New module `ochm-tests-jmh`:**
- Contains the JMH benchmarks, the runners (`CompareRunner`, `CacheCompareRunner`, `CacheChurnRunner`, `CacheFootprintRunner`) and `bench.sh`.
- The benchmarks are main sources (the usual JMH module layout), so the annotation processor runs on the main compile.
- `jmh-core`, Caffeine and Coherence are this module's dependencies only. `ochm` now has none besides JUnit for its tests.
- `bench.sh` builds `ochm` and the benchmarks in one reactor run, so the classpath is the fresh `ochm` jar. Results go to `ochm-tests-jmh/target/jmh-results`.
- The benchmarks use only public API (checked), so they needed no changes beyond the package name.

**Unchanged on purpose:**
- `ochm` keeps its JUnit tests: unit, randomized differential, and async/factory tests.
- The benchmarks' implementation label `switchx` was kept at first, so the committed result files would remain comparable.

**Checks:**
- `mvn clean test` from the root: all four reactor projects build; 86 ochm and 19 samples tests pass.
- `bench.sh -l` lists the benchmarks, and short smoke runs of the standard, cache and footprint modes work.
- `run.sh` still runs the demos.

**Docs:** design-doc layout note and root README updated. Older sections and the historical result READMEs keep the old names and paths.

*"rename the label to ochm then commit everything"*

- The benchmarks' implementation label `switchx` is now `ochm`: `Maps.OCHM`, `-p impl=ochm`, columns `ochm` and `ochm -RestrictContended`, and `ochmMap` in `IterationBenchmark`.
- Result files committed earlier still say `switchx` for the same implementation; the design-doc layout note says so.
- Rebuilt and smoke-tested (`ReadBenchmark.getHit`, `-p impl=ochm`).
- Committed together with §44.

---

## 45. Physical-machine long run; randomized stress tests; two unbounded-growth fixes

*"do a then b. i will decide for c later. now you run on physical machine with JAVA_HOME at /opt/java/jdk-25.0.5.0.3"* (a = complete benchmark run on the current code, b = long randomized stress test, c = `TimedNode`, not started)

**(a) Long run** (i7-3770, 4 cores / 8 hardware threads, 09:59–12:30, no errors; `docs/bench-results/2026-11-28-physical-long-run/`, design §10.12):
- Caffeine and Coherence had to be downloaded once on this machine.
- Same picture as the VM. `putIfAbsent` hits +84 % against the JDK map; 1 K iteration level; 1 M iteration −9 to −13 % (larger nodes, which is what `TimedNode` would fix); single-thread `containsKey`/`getHit` −3 to −12 %.
- Factory-cache TTL reads 4.1× the plain map, 4.7–7.2× Caffeine; unthrottled churn 2–3× Caffeine; footprint identical.

**(b) New module `ochm-tests-stress`** (`StressTest`, `EventShadow`; in package `org.ochm` to read `indexStats()`):
- Two model-checked tests (timekeeper off / thread): owner threads check 13 random operations against a per-thread model with expiry windows. Shared writers run alongside. Listener shadows in every ordered delivery mode must equal the map at the end.
- A `clear()` race test.
- An index-bound test under full-speed put+remove with a 1 h TTL.
- **First run:** the model and event tests passed. The index test failed: index 21.8 M for 10 k live entries.
- **Traced:** a single sweep never finished and the index reached 76 M. Then the writers died of OutOfMemoryError, which the test had not reported.
  - Cause: same-TTL nodes all go to the head of one slot. A sweep step there resumes near the head, and more than 1024 nodes arrive per drain.
  - **Fix 1, compaction credit:** 2 extra visits per intake node, exempt from the time budget (design §5.7).
- **With fix 1 the index stayed at 10 k,** but the intake (one drainer against 7 writers) ran out of heap within 2 s.
  - **Fix 2, back-pressure:** each stripe has an approximate `pending` count. Above 16 384, the writer drains itself, or waits at most 1 ms for another drainer. This runs outside the bin lock (design §5.8).
- **Test hardened:** writer exceptions now fail it; fixed bounds for the index (113 K) and the intake (4 M); `-Dstress.trace=true` prints samples.
- **Mutation checks:** without the credit, index 2 M at 0.5 s. Without back-pressure, intake 6.7 M at 1 s.
- **Long stress run, 600 s per test:** about 20 billion operations, all passing. Index peak 10 002; intake peak 124 K.
- **Rerun of the write benchmarks:** standalone `Ttl.putRemove` per-entry 5.08 → 7.08 ops/µs; others unchanged; churn within noise.
- 86 unit, 19 sample and 4 stress tests pass. Root README lists the new module.
- Committed (*"commit everything"*), now a0103a1. The user's earlier commit 346e8eb had added the raw session log `.claude/97338bb7-….jsonl`, and it was pushed. On request (*"remove session log and commit"*), history was rewritten locally: 346e8eb dropped, later commits replayed on 8e46e9f (8879cf3 → a0103a1, 09c9a8a → aa8c6fc, 94e549d → c4af77e), old state kept on the local branch `backup/before-session-log-removal`, and `.claude/*.jsonl` added to `.gitignore`. Not force-pushed: `origin/master` still has the log until the user pushes with `--force-with-lease`.

---

## 46. Interface-first API, `var`, javadoc

*"now review the overall code and try to Maximize interfaces usage over concrete classes. also Maximize var keyword usage whenever appropriate and finally update javadoc to reflect new design and new changes to CHM"*

**Interfaces** (design §6.3, §10.13):
- New `ExpiringMap<K,V> extends ObservableMap<K,V>` holds the TTL API, the constants `EXPIRY_NEVER`/`KEEP_TTL` and `mappingCount`. `ObservableConcurrentHashMap` implements it; `Cache` extends it, so its repeated declarations are gone.
- Code outside the class now uses interfaces for fields, parameters, returns and locals wherever no class-only method is needed. The class stays for constructors, parallel bulk operations and package-private test hooks.

**Defect found by the review:** `CacheFactory`'s timekeeper list compared caches with `equals`. Maps are equal by content, so an empty cache could be left off the list or removed in another cache's place, and the timekeeper then never drained it. Fixed with identity. New test `timekeeperServesEqualCachesSeparately`, which fails with `equals`.

**`var`** in all modules except the JDK-derived core file:
- loops and try-with-resources;
- 259 locals that a javac Tree-API tool (`VarFinder`, in the scratchpad, not committed) proved to have the same declared and initializer type. Poly expressions were excluded.

**Javadoc:**
- new class description: what the fork adds, its cost, and its differences from the JDK map;
- two orphaned comments fixed; `size`/`isEmpty`/`mappingCount`/`clear` updated;
- all public members documented; doclint clean. README gained an "API at a glance" section.

**Checks:** 87 unit, 19 sample and 4 stress tests pass. Quick `Ttl.getHit` unchanged: ocm 23.1, ocmCache 94.6 ops/µs (higher is better).

Committed on request (*"update session transacript and commit everything"*), with this transcript, as 8fedeb8, and pushed (*"push it"*).

---

## 47. Architecture and design document

*"now i want you to rewrite expiry design doc as architecture and design doc. start with main concept and features or conccurentmap in java 25 then explain in simple and clear terms chm design principles and features. next state our goal then go deeply in OCHM architecture and design step-by-step with a rational behind every decision. in fact i want you to clearly explain the path from CHM to OCHM"*

**New `docs/architecture.md`**, written from the current code (not from the old plan). It has four parts:
- **Part I:**
  - §1: `ConcurrentMap` in Java 25: its contract, the atomic operations, iteration, the two JDK implementations, and the platform changes that matter (JEP 491, compact headers);
  - §2: how CHM works, in plain terms, ending in ten principles (P1–P10) that OCHM must keep.
- **Part II, §3:** features, requirements R1–R9 with reasons, the rule ("reads observe; writes and maintenance mutate"), non-goals, and why fork rather than wrap.
- **Part III, §4–§13:** the path from CHM to OCHM in ten steps. Each step gives what CHM has, the problem, the decision, why, and what it costs:
  - §4 ticks; §5 the node fields; §6 reads that hide; §7 writes that treat expired entries as absent (and the untimed fast paths); §8 the expiry index;
  - §9 maintenance without threads (shared expiry, compaction, back-pressure); §10 events and the three delivery modes; §11 `CacheFactory` and the timekeeper;
  - §12 the interface chain; §13 serialization and the edges.
- **Part IV, §14–§19:**
  - §14: the architecture in one picture, the life of one entry, the threads;
  - §15: measurements, with legends;
  - §16: the tests and mutation checks;
  - §17: the decision register;
  - §18: what is left out;
  - §19: what came from which system.

**The old document** was renamed `docs/design-history.md` with `git mv`, unchanged except for a note at the top. It keeps the source-reading notes, the phase status and every measurement. This transcript (§1–46) and the `docs/bench-results/` READMEs cite its section numbers; the READMEs now name the new file.

**References:**
- every `design §N` comment in the code now points at `architecture.md` (54 section references and 2 file references in 16 Java files, remapped by a script that stops on an unmapped section);
- every internal `§` reference in the new document resolves;
- the README links both documents.

**Two doc errors fixed along the way:**
- `ExpiringMap` said an entry becomes invisible "between one and two ticks" after its TTL. In fact it becomes invisible at the first tick boundary at or after the TTL, so at most one tick late (`deadlineAt` and `tickAt`; `entryIsNeverHiddenBeforeItsTtlAndAtMostOneTickAfter`).
- A javadoc comment for `destroy()` sat on the constant `DESTROY_FLUSH_NANOS`, together with its `@SuppressWarnings`. Both are back on the method, and the constant has its own comment.

**Checks:** 87 unit, 19 sample and 4 stress tests pass; `javadoc -Xdoclint:all` reports no errors.

---

## 48. Developer manual

*"now write a developer manual markdown doc that explain OCHM API, example of its usage, best practices to have multiple fast and scalable in-process caches and OCHM usage pitfalls"*

**New `docs/developer-manual.md`**, for users of the library (the internals stay in `architecture.md`):
- §1 getting started: requirements, the four `--add-exports` flags with the exact error when they are missing, where to set them (Maven, Gradle, the JAR manifest, `JDK_JAVA_OPTIONS`, the IDE), and a first map and cache;
- §2 the types, and standalone map against factory cache;
- §3 expiry:
  - TTL values;
  - what every operation does to the TTL;
  - when an entry becomes invisible and when it is removed;
  - the maintenance hooks;
- §4 events:
  - listener methods and event accessors;
  - registration;
  - choosing a delivery mode;
  - what is reported, and rejected events;
  - a table of which thread runs a listener;
- §5 `CacheFactory`: every `FactoryConfig` and `CacheConfig` option with its default, schemes, the lifecycle, and statistics with what to watch;
- §6 eight recipes from the samples (read-through, sessions, rate limiter, dedup, secondary index, change feed), plus futures for slow loads and testing with a manual clock;
- §7 best practices for many caches: structure, reads, writes, TTL choice (with jitter), listeners, memory, tuning, and a checklist;
- §8 33 pitfalls (expiry, events, factory and caches, map semantics);
- §9 a quick reference.

**Checked against the code:**
- all snippets were compiled and run in a scratch program;
- five stated behaviours were confirmed by running them: double delivery to a listener registered in two scopes, `put(…, ZERO)` deleting, `merge` resetting the TTL, `MANUAL` reads keeping the old tick until `runTimekeeper()`, and a destroyed cache's old reference still working, detached;
- the missing-flag error text was captured from a real run;
- every internal `§` reference resolves.

The README and `architecture.md` link the manual.

**Defect found while writing pitfall 8.24:** a destroyed cache that had no expiry index rejoins the factory's timekeeper list on its first TTL write through a stale reference (`wheelCreated` does not check `isDestroyed()`). It then stays on the list until the factory closes: a small leak, plus needless drains. Reproduced with a scratch program (list size 0 after destroy, 1 after the write).

**Fixed on request** (*"yes fix it with a regression test"*):
- **The refusal:** `addTimed` refuses a destroyed cache.
- **The race:** `destroy` now marks the cache destroyed **before** removing it from the list, and does the removal under the list's monitor, the same one `addTimed` holds. A destroy racing the first TTL write therefore always ends with the cache off the list. `CacheImpl.markDestroyed()` now only sets the flag; the factory then calls `destroy(...)`.
- **New tests:**
  - `timekeeperDoesNotTakeOnADestroyedCache`: deterministic, `MANUAL` mode, no caller fallback. It covers a destroyed cache without an index (first TTL write after the destroy) and one with an index, against a live control cache;
  - `destroyRacingTheFirstTtlWriteLeavesNothingOnTheTimekeeper`: 1000 rounds of the write and the destroy started together.

  The deterministic test failed on the old code; with only the new check removed, both fail.
- **Docs:** architecture §11.3 and §16, and pitfall 8.24, were updated.
- **Checks:** 89 unit, 19 sample and 4 stress tests pass.

§47 and §48 committed together on request (*"update session transcript and commit everything"*), with this transcript. Not pushed.

---

## 49. Critical review on a 16-CPU VM; two fatal bugs fixed; large-heap comparison with G1

*"as principle software engineer and from crtical code review point i want you to first to read the OCHM code and try to find hidden memeory leaks and bugs, then i want you to run stress tests with large heaps (larger than 32GB) with G1 garbage collector, you should comapre OCHM with Caffiene and original CHM. use http proxy at 192.168.113.79:17000 to access the internet"* (sent again after a disconnection: *"continue test to fix this fatal error"*)

New VM: 16 vCPUs (Xeon E7-8890 v3), 48 GB. Maven downloads went through the proxy, set in a scratch settings file passed with `-s` (`~/.m2` configuration unchanged). Every finding below was reproduced by a scratch program before it was reported.

**Fixed:**
1. **Deadlock: reads inside compute functions.**
   - Reads (expired hits, `size()`, `isEmpty()`, `mappingCount()`) ran full maintenance, which locks other bins to remove entries.
   - Two compute functions on two bins, each reading an expired entry, deadlocked (3 out of 3).
   - `nextExpiryDelay()` waited for a running drain. Called inside a compute function while the drainer waited for that bin, it deadlocked. On a factory cache the drainer is the timekeeper, so every cache of the factory stopped expiring (0 of 1000 entries expired in the reproduction).
   - **Fix:** reads now do only the lock-free part of maintenance (transfer, walk, hand-off, compaction; `drainOnRead`), at most once per tick; `nextExpiryDelay()` returns 0 instead of waiting. The next write, the timekeeper or `expireNow()` removes what reads handed off. `expireNow()` must not be called while holding a bin lock (documented).
2. **Entries reappeared after being reported gone (factory caches).**
   - Reads use the cached tick, which runs behind the real clock. `setTtl` found an entry expired by the real clock, returned false and left it in place. `getTtl` decided with the real clock. In both cases the next `get` still returned the value.
   - The stress test's model check found it on 16 CPUs, about 1 run in 4; the original code had it too.
   - **Fix:** `setTtl` removes an expired entry under the bin lock it holds (DELETED(EXPIRED), counted), as every other write does; `getTtl` uses the read clock. After the fix: 0 model errors in 8 runs.

**Tests:**
- New `readsInsideComputeFunctionsNeverDeadlock` and `nextExpiryDelayInsideAComputeFunctionDoesNotWaitForTheDrainer` (both fail on the old code), and `anEntryReportedGoneStaysGoneForReadsOnTheCachedTick` (fails without fix 2).
- `sizeDrainsDueEntries` became `sizeHandsDueEntriesOffAndTheNextWriteRemovesThem` (new behaviour).
- `StressTest` now sizes its event threads to its writers (`EVENT_THREADS = max(4, THREADS / 2)`). With 16 writers against the default 4 event threads it got millions of (by design) rejected events, on the old code as well.
- 92 unit, 19 sample and 4 stress tests passed at that point; the stress tests pass 3 out of 3 on 16 CPUs (95 unit tests after the listener-`Error` fix below).

**Found (documented as pitfalls in the manual; the first was then fixed):**
- **A listener `Error`** (not a `RuntimeException`) skipped the write's bookkeeping. The entry was then never indexed, never removed and never reported as expired, and with `SYNC_UNDER_LOCK` `size()` stopped counting it. Fixed afterwards, see below.
- **Class-loader retention:** the `SYNC_AFTER_LOCK` per-thread state (a `ThreadLocal` value) pins the OCHM class loader in long-lived threads. Checked with a plain listener class: the loader is collected when the thread ends, and pinned while it lives.
- **Unclosed factories are never collected:** their timekeeper thread references them.
- **Removed TTL entries stay reachable from the expiry index** until compaction, up to about the live set again (measured below).
- **A stale reference to a closed factory's cache** reads with a frozen cached tick (low; pitfall 8.24).

**Listener `Error`s fixed** (*"fix the listener Error bug, update relevant docs, then commit and push"*):
- **Delivery:** `ListenerSupport` catches an `Error` at the delivery boundary and returns it; the other listeners still get the event, and nested mode-B deliveries still run.
- **Bookkeeping first:** the map records the `Error` in the `WriteOp` and finishes the operation (`afterTimedWrite` now files the written node before calling listeners). Only then does it rethrow.
- **Batches and clears:** `expireBatch` finishes its batch before rethrowing, and `clear()` with per-entry events finishes every bin.
- **Factory threads:** `entriesCleared`/`cacheDestroyed` tell every listener first; `CacheFactory.close()` still destroys every cache; the timekeeper logs and goes on with the other caches; event threads log.
- **Tests:** three new `EventTest` tests (a write, an expiry batch, `clear()`). All fail without the fix: the other listener missed the insert, 50 entries were dropped from the index, and `clear()` left 100 entries.
- **Docs:** the `MapListener` javadoc, architecture §10.1, §16 and §17, and manual pitfalls 8.16 and 8.35.

**Large-heap comparison** (`ochm-tests-jmh/large-heap.sh`, new `LargeHeapRunner`; 36 GB heap, G1 defaults, compressed oops off; results in `docs/bench-results/2026-11-30-large-heap-g1/`):
- **Memory, 100 M entries, `Integer` key as value:** jdk 67 B, OCHM 83 B (+16 B without compressed oops), Caffeine 67 B untimed and 123 B with expiry.
- **Throughput (M ops/s, 16 threads):**
  - populate: jdk 38.6, ocm 30.7, Caffeine 24.8; with TTL: ocm 8.2, ocmCache 9.0, Caffeine 6.1;
  - mixed: jdk 21.5, ocm 23.6, Caffeine 19.1; with TTL: 17.0 / 20.4 / 12.1.
- **TTL write-heavy load is capped by the single drainer:** about 8–9 M timed inserts/s.
- **Churn at 3 M/s, TTL 30 s (90 M live):** OCHM kept 1.006–1.023× the ideal. Caffeine reached only 2.45 M/s, with peaks of 1.48× and peak RSS 34 GB against 17 GB. Only the factory cache emptied itself when idle.
- **removeChurn (50 M live, 1 h TTL):**
  - OCHM's live heap oscillates between 4.3 and 7.6 GB (up to 153 B per live entry); Caffeine stays flat at 6.2 GB.
  - `ocm:none` had 12 full GCs (about 1.1 s): G1 was overwhelmed by promotion churn of 56-byte nodes. Its live heap was flat, so it is not a leak.
- `large-heap.sh` fix: the run length is `RUN_SECONDS`, not bash's own `$SECONDS`.

**Docs:**
- architecture §6.1, §9.1, §9.6, §9.7, §11.3, §16 and §17;
- manual §3.5, §4.6, §7.6, and pitfalls 8.4, 8.13, 8.14 and new 8.34–8.37;
- the javadoc of `size`/`isEmpty`/`mappingCount`/`expireNow`/`nextExpiryDelay`;
- the README.

Committed on request (*"fix the listener Error bug, update relevant docs, then commit and push"*), with this transcript. The push from this VM failed: the remote is HTTPS and git has no GitHub credentials here.

---


## 50. Class-loader fix; long stress run on 16 CPUs

*"do 4 and 6 now"* (4: the class-loader leak from §49; 6: a long stress run on the 16-CPU VM)

**4. Class-loader leak fixed.**
- **Change:** the mode-B per-thread state in `ListenerSupport` is now an `Object[]` holding a flag and an `ArrayDeque`, so only JDK types stay on the thread. OCHM objects are in it only while a delivery runs.
- **Why:** it used to be a `Delivering` object, an OCHM class. Every long-lived thread that delivered an event therefore pinned OCHM's class loader, so an application server's pooled worker kept an undeployed application alive.
- **Also:** the flattening queue is now dropped when its delivery ends, so a burst no longer leaves a large array on the thread.
- **Test:** new `ClassLoaderReleaseTest` loads OCHM and a listener in a fresh class loader, delivers on the test's own (long-lived) thread, drops the loader, and checks it is collected. It fails on the previous code.
- **Docs:** manual pitfall 8.36, architecture §10.5, §16, §17.

**6. Long stress run (600 s per test, 16 CPUs).**
- **First run:** removeChurn (4.37 billion pairs) and clearRacing (5.13 billion ops) passed. The two model tests failed, with no model errors: a few async events were rejected (9 and 9,912), and the test required zero. Rejection when a queue is full is the design (D8); more event threads made it rare, not impossible.
- **Test change:** the stress test now checks what D8 guarantees.
  - Every event is delivered or rejected, and every rejection is reported once (`rejectItem`, `CacheStats.rejectedEvents`).
  - Keys without a rejected event must replay exactly; keys with one have a known gap and are excluded.
  - New `-Dstress.eventQueue` option: with 256 slots per thread, 4.3 million rejections, still all exact.
- **Second run:** the two model tests failed again, on `flushEvents` timing out. This was my own bug in the new test helper: it capped the kept errors with `ConcurrentLinkedQueue.size()`, which walks the queue, and a gapped key produces an error per later event. The helper now keeps the first error per key: bounded, and constant time.
- **Third run, all 4 tests passed, about 23.7 billion operations:**
  - model-checked without timekeeper: 7.24 billion checked operations, 96 rounds;
  - with timekeeper: 7.32 billion, 97 rounds;
  - clearRacing: 5.08 billion operations, 202,138 clears, 0 rejected;
  - removeChurn: 4.04 billion put+remove, index peak 10,002 (bound 112,768), intake peak 259,913 (bound 4.2 M).

**Checks:** 96 unit, 19 sample and 4 stress tests pass.

Committed on request (*"commit it"*), with this transcript; to be pushed by the user.

---


## 51. Earlier index sweeps: measured, then rejected

*"start with the earlier sweeps"*

**Goal:** lower the memory held for removed TTL entries. On a 36 GB heap the live heap swung up to 1.8× the entries' size.

**Method:** the sweep trigger (garbage above 100 % of the entries) and the sweep speed (2 visits per filed node) were made temporarily settable. Seven combinations were measured on removeChurn (50 M live keys, 10 s live-heap sampling; new runner option `--sample-s`).
- Starting earlier alone (25 %/2) or sweeping faster alone (100 %/4) did not lower the peak.
- 50 %/4 cut it from 151 to 117 B per entry, and single runs suggested no throughput cost.
- Confirming runs at 50 %/4:
  - removeChurn peak: 117 B (standalone) and 120 B (factory cache), against 151–153 before;
  - mixed workload, end of run: 135 B (was 151) standalone and 116 B (was 162) factory cache;
  - Caffeine: 124 B in removeChurn, 137 B at the end of mixed.

**Controlled A/B** (old against new, alternating, twice each, 30 s sampling): pairs/s 3.33 / 2.85 / 3.94 / 3.41. That is −13 to −15 % throughput for −25 % peak memory. The extra visits run on the single drainer thread, which already limits TTL writes; the single runs' ±10 % noise had hidden the cost.

**Decision (user):** *"Revert to the old sweeps"*. The map class is back to the committed version. The measurements are kept in the large-heap results README (addendum) and in architecture §9.4.

119 tests pass. Committed on request (*"commit it. go ahead with TimeNode as new branch..."*), with this transcript; to be pushed by the user.

---


## 52. `TimedNode` and several filing threads (branch `timednode-sharded`)

*"commit it. go ahead with TimeNode as new branch. use several filing threads in new TimeNode based design. be paronide about hidden bugs or deadlocks."*

Master committed (ced3002), then branch `timednode-sharded` created. Not committed on the branch.

**Stage 1: `TimedNode`.**
- **The change:** `Node` is the JDK's again (4 fields). Entries with a TTL use `TimedNode` (`deadline`, `nextExpiry`), and `TreeNode` extends `TimedNode`.
- **Giving a plain entry a TTL** replaces its node with a `TimedNode` copy under the bin lock (`store()`). For a bin's head, the under-lock events fire first; every caller records its events before `store()`.
- **Type safety:** the index structures and the three `Unsafe` accesses are typed `TimedNode`, so the compiler rejects using the index offsets on a plain node.
- **Copies keep their class:** `copyOf` for transfer and untreeify, `newNode` for inserts and `readObject`.
- **Measured:** plain entries cost exactly the JDK map's bytes: 55.8 against 55.6 B with compressed oops, 73.3 against 73.3 B at 36 GB.
- **`TimedNodeTest` (7 tests):**
  - replacement at the head, middle and tail through every TTL write;
  - readers and iterators while nodes are replaced;
  - resize and tree bins;
  - serialization;
  - per-key event order under contention.
- **Mutation checks:** replacing the head without the hook fails 3 of 3; plain copies at resize fail. The resize test first exercised no copies (one node per bin); it now uses random hashes.

**Stage 2: sharded index.**
- **The layout:** `ExpiryIndex` holds up to 8 shards (one per 4 CPUs; 1 on up to 7 CPUs; created on first use), each a complete wheel. Writers file into and drain their own shard.
- **Correctness does not depend on the shard:** filing claims the node by CAS, expiry validates by key, and compaction judges by the table.
- **Bugs found and fixed while building it:**
  - **Starvation:** a writer whose own shard always had work never drained other shards, so an abandoned shard kept its expired entries. Fixed with a 1-in-4 scan of all shards from a random start.
  - **Two-map deadlock, which exists on master too:** X's expiry listener drains Y, Y's drains X. Fixed with `DRAINING`, a per-thread `int[]`: a thread inside a drain never waits for, or starts, another.
  - **Compaction trigger:** it counts all shards, with a slack per shard, plus a per-shard growth test so that a clean shard does not sweep repeatedly.
- **`ShardTest` (6 tests):**
  - 8 writers, every entry expired exactly once;
  - an abandoned shard still drained;
  - no starvation;
  - `expireNow` inside drains never waits;
  - cross-map drains never deadlock;
  - `nextExpiryDelay` is the minimum over shards.
- **Mutation checks:** without the random scan the starvation test fails; waiting inside drains deadlocks two maps (with one shard too).
- **Profile:** the first sharded version loaded only 11.4 M TTL inserts/s. Flight Recorder put half the samples on reading the shards' gate fields, which shared cache lines with counters the drainer writes per node.
  - **Fix:** padded gate fields (`WheelGate`), and own shard only on 3 writes in 4 → 20.5 M/s.
  - Disabling the scan of all shards did not change throughput.

**Checks:**
- 109 unit, 19 sample and 4 stress tests pass, also with `-XX:ActiveProcessorCount=4` (1 shard).
- 600 s stress on 16 CPUs passed: about 31.4 billion operations, index peak 53,862 (bound 112,768).

**Results** (36 GB G1, 16 threads, against master in the same session; `docs/bench-results/2026-11-30-timednode-shards/`):
- **No TTL:** 83.1 → 67.1 B per entry (the JDK map: 67.2); loading 28.4 → 37.0 M/s.
- **TTL loading:** 8.9 / 9.7 → 18.1 / 20.9 M/s (standalone / factory cache).
- **TTL put+remove pairs:** 3.9 / 4.8 → 9.3 / 9.7 M/s.
- **Unchanged:** the mixed workload, churn, and memory for removed entries.

**Docs:** architecture §5 (rewritten), §8.2 (shards, padding), §9.1, §9.4, §9.5, §11.3, §14.1, §15, §16, §17 (D3 superseded) and §18; manual memory guidance and `expireNow(budget)`; javadoc of `expireNow(int)`.

---


## 53. Open items on the branch: reads, Caffeine, shard setting (2026-12-01)

*"go ahead with 1,2 and 3"*: re-measure reads and iteration, compare with Caffeine on the branch, and make the shard count configurable.

**Shard setting.**
- **API:** `CacheConfig.Builder.expiryShards(n)`: 1, 2, 4 or 8, or 0 for one per 4 CPUs (the default). It is part of config equality and `toString`, and `CacheImpl` passes it to the map.
- **Test:** `FactoryTest` checks validation, equality and that a 1-shard cache uses one shard under 16 writers. Dropping the wiring fails it (mutation check).
- **Docs:** manual config table and memory guidance; architecture §8.2.

**Benchmarks.**
- **New variants:** `ochmTtl` (standalone map, one-hour TTL) and `ochmCache` (factory cache with that TTL) in `ReadBenchmark`; `ochmTtl` in `IterationBenchmark`.

**Read regression found and fixed.**
- **Symptom:** on the branch, plain hits and misses were 8–10 % slower than master; the JDK control was unchanged.
- **Cause:** `-XX:+PrintInlining` showed `liveValue` at 48 bytes "failed to inline: too big" at colder call sites (it was 28 on master; `MaxInlineSize` is 35).
- **Fix:** split into a 26-byte `liveValue` and `timedValue`. Misses recovered; plain hits were still −5 %.
- **Second regression, from another session's quiet-machine check:** `containsKey` at 1M was 18 % slower than master. A variant with no check ran at JDK speed, so the cost was the dependent load of `instanceof`.
- **Second fix:** skip the check in a map with no expiry index (33 bytes). This is safe because the index is created before the first `TimedNode` is stored, and never removed.
- **Final, against master (2 alternating rounds):** plain hits +4 % (1K) and +8 % (1M); `containsKey` +3 to +3.5 %; misses ±2 %.
- **Tried and dropped:** exact class compares, which were no faster or over the size limit.
- **Remaining:** factory-cache hits on TTL entries are 10 % slower at 1K (0.9 ns) and within error at 1M.

**Clock reads.**
- One `System.nanoTime()` costs 22 ns on this VM, so standalone TTL hits run at 26 ops/µs against 103 for factory caches (master the same).

**Iteration.**
- **No TTL:** 1M entries 1–7 % slower than the JDK map, from 12–20 % on master.
- **With a TTL:** 45–72 % slower, on master too (per-entry check loop); not tuned.

**Caffeine (36 GB, 16 threads, TTL; mixed re-run on the final code).** Ours compared with Caffeine:
- loading 19.3–21.8 against 6.2 M/s;
- mixed 15.5–17.0 against 11.9;
- put+remove 8.8–9.6 against 3.0;
- 83 against 123 B per entry;
- at 3 M/s churn, Caffeine reached 2.7 M/s, kept up to 1.6× the ideal entries (ours 1.01×), with p99 pause 354 against 218 ms;
- without a TTL: 24.2 against 22.6 (the JDK map) and 17.8 (Caffeine) M ops/s mixed.

Caffeine holds less memory for removed entries (124 against 151–166 B at peak).

**Checks and results.**
- **Tests:** 133 pass.
- **Results:** `docs/bench-results/2026-12-01-reads-iteration-caffeine/`.
- **Coordination:** another session benchmarked the same tree. I paused builds and benchmarks while it ran; it then handed its findings and open items to this session.
- **Docs:** architecture §5 (read check rules), §15 and §18; manual §2.3 (OCHM, Caffeine or the JDK map).

---


## 54. Maximum size that rejects instead of evicting (branch `max-size`, 2026-12-01)

*"i mis-explain a requirement. i want the ttl-aware map to have maximum size and if the map will be full then no eviction will be employed but only the map will reject the new incoming items with rejectItem event"*

**User decisions** (asked):
- **Silent:** the caller sees an ordinary result, and only `rejectItem` reports the drop.
- **Approximate:** the limit reads the striped counter; no exact reservation.

**API:**
- `setMaxSize(long)` and `maxSize()` on the map; `ExpiringMap.maxSize()`, `rejectedInsertCount()`;
- `CacheConfig.Builder.maxSize(long)`;
- `MapEvent.Cause.MAP_FULL` and `isMapFull()`.
- `rejectItem` now has two causes. Its event has id `ENTRY_INSERTED`, the key and the dropped value. It goes to every registration for the key, in every mode, on the writer, after the lock.
- The limit is serialized (field `maxSize`; older streams: none).

**Rules:**
- **Dropped:** writes that would add a node: empty bin, chain tail, tree bin (absent key).
- **Always proceed:** updates, removals, and writes over an expired entry of the same key (node reuse).
- `computeIfAbsent` does not call its function when full; `compute` must.
- Rejected writes still run maintenance.

**Bugs and costs found while building it:**
- **Cost:** summing the counter cells on every insert made bounded inserts 2–3× slower (40 → 13 M/s without TTL, 20 → 13 with).
  - **Fix:** `sizeSeen`, a sampled sum, refreshed by one insert in 64. The counter is summed exactly only within 4,096 of the limit; the risk of missing that window is about e^-64.
  - **After the fix:** a limit costs nothing measurable with a TTL; without one, inserts run at 34–38 against 36–47 M/s.
- **Seeding:** `setMaxSize` and deserialization must seed the sample. Without that, inserts went 23–37 over the limit (mutation check).
- **Overshoot is real but small:** 1–6 over 20,000 with 8 writers. One sampled run under test load saw 53, so the test bound is 16 per writer.

**`MaxSizeTest` (15 tests).** Mutation checks were caught at every insert point:
- the fast path;
- chain and tree in `putVal`;
- maintenance on rejection;
- `computeIfAbsent` (chain and tree: function called first);
- `compute` tree;
- `merge` chain;
- `computeIfAbsent` empty bin;
- no sample refresh;
- no seeding in the setter or in `readObject`.

The first run left the `computeIfAbsent` chain mutation alive; the test was tightened.

**Checks:** 148 tests pass.

**Docs:** architecture §10.9 (new), §16, §17 and the §10.1 listener comment; manual §3.6 (new), the listener table, the config table, pitfalls 8.27/8.27a, §2.3 and the checklist.

---

## 55. Why iteration over a TTL map was slow; shared `WriteOp` (2026-12-05)

*"why iteration on ttl map is slow"*

**Investigation** (a probe program and a scratch copy of the map with the expiry check switchable):
- 1M sequential keys, `forEach`, ns per entry: JDK map 14.1, TTL map 40.3, TTL map with the check off 36.2, TTL map after a full GC 17.0. The check costs about 10 %; a GC, which only moves objects, removes most of the gap.
- JFR allocation profiling: every timed write allocated a `WriteOp` (`beginTimedWrite`) next to its `TimedNode`, so the nodes were spread over about twice the memory with garbage between them.
- The benchmark's sequential keys exaggerate it: they make every map's traversal an ideal sequential sweep. With scrambled keys the TTL map was about 11 % behind the JDK map.
- The 2026-12-01 explanation ("the per-entry check loop") was wrong.

*"go ahead"* (fix the allocation, make the benchmark more realistic, correct the docs)

**Fix:** a timed write on a map without listeners reuses an immutable `WriteOp`, cached per thread stripe in each map (`sharedOp`, 16 references apart) while the tick, deadline and `KEEP_TTL` flag match. Safe because every later write to an op happens only when listeners exist; writes with listeners keep their own op (mode D queues it).

**Tests:** new `ExpiryTest.writesInOneTickWithDifferentTtlsKeepTheirOwnDeadlines`. Three mutants fail it: no deadline check, no `KEEP_TTL` check, sharing while listeners exist. 126 unit, 19 sample and 4 stress tests pass.

**Benchmarks** (before = `5596afc` in a scratch worktree; `docs/bench-results/2026-12-05-shared-writeop/`):
- `IterationBenchmark` gained `-Dbench.keys=scrambled` and `-Dbench.gcAfterSetup=true`. `CompareRunner`'s table now shows the `ochmTtl` and `ochmCache` columns, which it had silently dropped.
- TTL map, 1M sequential keys, ns per entry (lower is better): `forEach` 20.5 → 14.4, `values` 21.6 → 14.9, `reduceValues` 23.5 → 16.3 (JDK map 11.5 / 11.9 / 15.3): 1.07–1.26× the JDK map, from 1.5–1.9×.
- After a full GC and with scrambled keys: before = after.
- Allocation while filling 1M TTL entries: 128 → 57 B per entry (JDK map 49).
- TTL updates with the default TTL +13–14 % (1 and 4 threads); per-entry TTLs and put+remove unchanged.

**Docs:** architecture §7.3, §15, §16, §17, §18; a correction note in the 2026-12-01 results README.

Committed on request (*"yes"*), with this transcript.

---

## 56. `reduceValuesSequential` at 1K: the per-entry check, accepted (2026-12-05)

*"why is reduceValuesSequential at 1K still slow"*

- **JMH, 5 forks** (µs per pass, lower is better): JDK map 9.3–10.0, plain OCHM 9.6 or 11 (the JIT inlines the ~190-bytecode loop body only when it judges the call site hot), TTL map 12.4–12.6 in every fork: a steady +2.7 ns per entry.
- **Scratch copy with the check switchable** (ns per entry): plain 10.3–11.1, TTL 12.0–12.9, TTL with the check off 10.3–11.0, TTL with an exact class test first 11.6. The check is the whole gap: `instanceof TimedNode`, the `deadline` load and a compare in a loop that otherwise costs about 10 ns per entry; at 1K nothing else hides it.
- **Options offered:** accept it; skip the check while no deadline can be due (needs a safely raised lower bound on all deadlines); exact class test (about 0.5 ns).

*"accept 1"*: accepted as the cost of hiding expired entries that are not yet removed (R2). Recorded in architecture §18. No code change.

---

## 57. Code review of the branch, and nine fixes (2026-12-05)

*"code-review high"* (the whole branch against `origin/HEAD`), then *"fix these 9 issues"*.

The review found nine issues. All nine are fixed, with a regression test for the first three;
the tests of 1 and 2 were checked to fail with the fix undone.

1. **Compaction stopped after mass removals** (important). The per-shard growth condition
   (`indexed - sweptAt > slack`) never held again once most entries were removed after a sweep:
   removed nodes stay counted, so the dead nodes, with keys and values, stayed until their
   deadlines (1 h in the test). Fix: a shard that alone holds more than `2 × size + slack` nodes
   always sweeps (more than half of them must be garbage). With one shard this is the old rule.
   Architecture §9.4.
2. **Under-lock listeners read the old value** when a plain head node became a `TimedNode`
   (`store()` fired the events before publishing the copy). Fix: the value is stored in the old
   head first. Architecture §5.
3. **`keySet(v).add` returned true for a key dropped by `maxSize`.** Fix: `addIfAbsent` and a
   `putVal` variant that reports the rejection; `entrySet().add` got the same treatment when the
   docs were updated. Architecture §10.9, manual 8.27a.
4. **The timekeeper could spin** on a drain that kept failing (`more = true` skipped the park).
   Fix: a failed drain sets `workLeft` and is retried after the usual park.
5. **An `Error` from maintenance hid the write's own result:** the write's own listener `Error`
   was lost, and a dropped insert was neither counted nor reported. Fix: `afterTimedWrite` combines
   both (in a local: the op may be the shared one), and `afterRejectedWrite` always runs both the
   maintenance and `rejectInsert`.
6. **`ExpiringMap.maxSize()` / `rejectedInsertCount()` were abstract**, breaking other
   implementations. Now `default` methods returning 0.
7. **Existing `rejectItem` handlers treated `MAP_FULL` as an event gap** (`PriceFeedPublisher`,
   `EventShadow`). They now check `isMapFull()`; manual §6.6 and best practices updated.
8. **`ListenerSupport.first` could grow a shared `Error`'s suppressed list without bound.** Now at
   most 8, never the same instance twice.
9. **Benchmark factory caches were never destroyed** (`Maps.factoryCache`; `PopulateBenchmark`
   makes one per invocation). The previous one is now destroyed when the next is made.

Tests after the fixes: 129 unit (3 new), 19 samples, 4 stress: all pass.

---

## 58. Stress campaign: no library bug found (2026-12-05)

*"do a comprehensive stress test to find any hidden bug/memory leak/concurrency/race condition"*

**New stress tests** (`ochm-tests-stress`, now 12):
- `StressTest`: the model check takes a key layout and a shard count. New variants: colliding keys
  (8 bins, large tree bins split and untreeified by resizes) and 8 expiry shards with the timekeeper.
- `ExtendedStressTest` (6): maximum size (exact entry peak through an under-lock counter; every
  rejection reported once in all three modes; no other event for a dropped insert); listener
  `Error`s in all three modes with `clear()` racing; re-entrant listeners and compute functions on
  two caches with `expireNow`, `nextExpiryDelay` and iteration (thread dump on a hang); live heap
  under long churn with caches created and destroyed; serialization, iteration, `equals` and
  `hashCode` racing writers; caches destroyed while written.

**Runs** (16 CPUs):
- 60 s per test: model checks 785 M, 780 M, 770 M and 24 M checked operations; remove churn
  1.16 billion put+remove (index peak 33 k, bound 113 k); `clear()` race 516 M operations and 22.7 k
  clears; listener `Error`s 616 M operations and 7.6 M `Error`s rethrown to writers; re-entrancy
  869 M operations, no deadlock; live heap flat at 75–222 MB over 60 one-second samples with 16 k
  caches made and destroyed; 1,237 serialized copies, all valid; 12 k caches destroyed while written.
- 30 s per test with 256-slot event queues: all pass, 14 M async events rejected and every one
  reported through `rejectItem`.

**Two failures, both in the new tests:**
- The maximum-size test first read the striped counter in a spin loop and saw 4,103 for a limit of
  4,000. That sum is no snapshot (it can see an insert and miss an earlier removal). The exact
  count peaked at 4,013 with 16 writers, within "a few per writing thread"; the test now allows 8.
- The memory test's index check after one `expireNow()`: shards are drained in turn, and an early
  shard compacts against the live count of the whole map, which still includes entries the later
  shards are about to expire. A second pass empties the index; not a leak.

Docs: architecture §5, §9.4, §10.1, §10.9, §16; developer manual §6.6, best practices, 8.27a,
8.35; README. Committed and pushed on request (*"update session script and other docs and commit
then push"*), with this transcript.

---

## Appendix: state and open items (updated 2026-12-05, §58)

**Repository state:**
- History is linear on `master`:
  - `79b0857` `TimedNode` and the sharded expiry index (§52);
  - `4afc32e` read-path fixes, `expiryShards`, Caffeine comparison (§53);
  - `ba987ae` maximum size that rejects instead of evicting (§54);
  - `4d6513f`, `c64db9c` shared `WriteOp`, iteration cost accepted (§55–56);
  - the review fixes and the stress campaign (§57–58), the commit that adds this appendix.
- Remote `cpsremote`: `master` pushed with §57–58.
- Remote `origin` (GitHub): the last fetched `origin/master` is `8c98bcf` (§48). §49 onward is not on `origin` as far as the local refs show; pushing from the 16-CPU VM failed for lack of GitHub credentials.
- The local branch `backup/before-session-log-removal` (§45) no longer exists.
- Tests: 160 pass (129 unit, 19 samples, 12 stress), §57–58. The 12 stress tests also passed at 60 s each (about 10 billion checked operations) and at 30 s each with 256-slot event queues (§58).

**Decisions taken since the previous appendix:**
- `TimedNode` (item c of §45): done (§52), together with several filing threads (sharded index).
- Earlier index sweeps: measured and rejected by the user (§51).
- Maximum size: rejects silently with `rejectItem(MAP_FULL)`, approximate limit (§54).

**Known gaps:**
- One `expireNow()` on a map with several expiry shards can leave garbage in the shards drained first (they compact against the whole map's live count); the next drain removes it (§58).
- The maximum size can be exceeded by a few entries per writing thread: 13 over 4,000 with 16 writers (§58), as documented.
- Memory held for removed TTL entries: up to 151–166 B per live entry at peak, against Caffeine's 124 B (§51, §53). The fix that was measured costs 13–15 % throughput and was rejected.
- Factory-cache hits on TTL entries: about 10 % (0.9 ns) slower than before `TimedNode` at 1K entries; within error at 1M (§53).
- Iteration over maps with TTL entries: 7–26 % slower than the JDK map at 1M (larger node, per-entry check); `reduceValuesSequential` at 1K 1.25–1.5×, accepted: it is the per-entry expiry check (§56). (Was 45–72 %, caused by `WriteOp` garbage between nodes, §55.)
- Standalone maps read the real clock: one `System.nanoTime()` is 22 ns on the VM, so standalone TTL hits run at about a quarter of factory-cache hits (§53).
- TTL inserts with the maximum size set but no TTL: 34–38 against 36–47 M/s (§54).
- Mode D under CPU saturation: events are rejected by design (bounded queues, D8) (§40, §50).
- `reduceValuesSequential` at 1K: −8 % (§41).
- `putIfAbsent` hits: 4–14 % behind Caffeine (§42).

**Not built yet (phase 3 candidates):**
- filter-based listener registration;
- `ExpiryPolicy` (per-entry policy `(k, v) -> Duration`);
- dropping expired nodes and copy-filing in `transfer`;
- hierarchical timer wheel;
- mode C (user `Executor`);
- `entriesExpired(List)` batching;
- per-cache `keyType`/`valueType` checks;
- `ExpiryScheduler`/pacer for standalone maps (design-history §5.4).
- Review items from §32 not done: 6 (precomputed per-key registration arrays), 8 (wheel in its own class).

**Benchmarks not yet run:**
- cached tick against `System.nanoTime()` on reads of TTL entries, as a benchmark of its own (design benchmark 2; §53 gives a first figure);
- B against D listener crossover (estimated ~1 µs per listener call);
- `./bench.sh -f 5 --pollute ReadBenchmark.getMiss` for the old +12 % `getMiss` difference; making `--pollute` the default in `CompareRunner`.
