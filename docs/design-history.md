# Entry expiry and map events for the CHM fork — design history

> **This is the original design document and development log, kept as a record.** The current
> design is described in [`architecture.md`](architecture.md). This file keeps what that document
> only summarizes:
> - the source-reading notes on other caches (§2);
> - the phase-by-phase implementation status (§10.1–§10.5, §10.13);
> - every measurement, with its analysis (§10.6–§10.12).
>
> Some early sections describe plans that changed. Examples: the `ExpiryScheduler` (§5.4) was not
> built, and the `Cache` sketch in §11 predates the interface chain. `SESSION-TRANSCRIPT.md` §1–46
> and the `docs/bench-results/` READMEs cite this file's section numbers. The file was named
> `expiry-design.md` until 2026-11-29.

Status: **decisions confirmed (§13)**; phase 1 (expiry core) implemented on branch `expiry-events` (§10.1). Base: `switchx.research.ConcurrentHashMap` (JDK 25 CHM fork, branch `perf-benchmarks`), **renamed `switchx.research.ObservableConcurrentHashMap` on 2026-11-26** so it no longer shares its simple name with `java.util.concurrent.ConcurrentHashMap`; earlier sections keep the old name where they describe history.

**Layout (since 2026-11-26):** Maven project `ochm-project`, package `org.ochm` (was `switchx.research`), with three modules.
- `ochm`: the library and its unit tests.
- `ochm-samples`: real-world usage samples (`org.ochm.samples`).
- `ochm-tests-jmh`: the benchmarks and runners (`org.ochm.bench`). Benchmark paths and commands in this document (`src/test/java/.../bench`, `./bench.sh`, `target/jmh-results`) are now under `ochm-tests-jmh/` (sources in `src/main/java/org/ochm/bench`).

Earlier sections keep the old names where they describe history. The benchmarks' implementation label is now `ochm` (`-p impl=ochm`, column `ochm`); result files and sections before 2026-11-26 evening call the same implementation `switchx`.

## 0. Scope

Decided requirements:

| # | Requirement |
|---|---|
| R1 | **Local, in-process map only.** Not partitioned, not clustered. |
| R2 | **Each entry stores its own deadline.** Global default TTL, per-entry override. |
| R3 | **Deadlines rounded to ~256 ms buckets**, so the expiry index stays small for large caches. |
| R4 | **Lazy expiry.** Expired entries become invisible immediately and are physically removed later. |
| R5 | **The map creates no threads for expiry.** Expiry maintenance runs on caller threads. **Amended:** event delivery *may* use threads owned by the `CacheFactory` when that performs better (§7.5). **Decided 2026-11-25:** a factory may also own **one timekeeper thread** for a cached clock and per-tick cleanup (§12). Caches created outside a factory keep the caller-thread mode. |
| R9 | **A `CacheFactory`** creates and manages several independent, named caches in one application (§11). |
| R6 | **Events on writes** (insert, the priority, and update), **on expiry**, and **on explicit removal**. No read events. |
| R7 | **No "before change" events** (no veto or modify hooks). |
| R8 | **Keep CHM's performance properties.** §1 lists them, and every decision below is checked against them. |

Non-goals for now:
- expire-after-access / sliding expiry
- size-based eviction
- persistence
- events on reads

---

## 1. CHM properties that must survive, and decisions that would break them

Each CHM strength below is paired with the expiry or event design that would sacrifice it.

| CHM property | Design decision that would sacrifice it | What this design does instead |
|---|---|---|
| **Reads take no locks and write nothing** (`get` = volatile reads + pointer chasing) | (a) Removing an expired entry inside `get` (needs the bin lock). (b) Expire-after-access / sliding expiry (a write on every read). (c) LRU/access-order bookkeeping on reads. | `get` only *hides* expired entries; removal happens on writes or maintenance (§5). Access-based expiry is a non-goal. Even Coherence 26.1 now routes reads on sliding-expiry caches as writes. |
| **Writes lock one bin, not the map** | A **single lock around the expiry index**. Coherence `LocalCache` does this, but it is fully synchronized anyway, so it loses nothing there. Here every TTL write would serialize on that lock. | Writers only push onto **lock-free, striped intake stacks** (§4.1), choosing the stripe by thread probe, the same trick `CounterCell` uses. The wheel itself is owned by the single drainer (the Netty/Caffeine split), so it needs no lock. |
| **No shared hot spot**: striped `CounterCell`s instead of one counter | All writers with the same TTL append to *the same* "current bucket" structure, a classic tail-CAS hot spot (e.g. one `ConcurrentLinkedQueue` per bucket). The **intake** is striped by thread probe, and its heads are padded like `CounterCell` (the false-sharing lesson from the benchmarks). No writer ever touches a slot. |
| **O(1) operations** | A globally sorted index: a priority queue, `TreeMap`, or Ignite-style skip list of (deadline, key). O(log n) per write plus allocation. | Bucketed hashed wheel: O(1) insert, O(1) amortized drain. |
| **No allocation on the hot path** beyond the node | An external index node per entry (`ConcurrentLinkedQueue` node ≈ 24 B, skip-list node ≈ 32–48 B, boxed deadline keys). | **Intrusive** index: the `Node` itself is the stack element, via a `nextExpiry` field (§3). Zero extra allocations. |
| **Concurrent resize with helping threads** (`transfer`) | An index that needs a node's *identity* to stay valid. `transfer()` and treeify/untreeify **copy nodes**, which would silently orphan index entries. | Index refs are **hints**. The drain re-validates *by key* and re-files the live node (§4.4). |
| **Weakly consistent, non-blocking iteration** | Iterators that remove expired nodes (writes during traversal) or lock bins. | Traversers **skip** expired nodes; they never remove them. |
| **Small nodes** (32 B at default JDK 25 settings) | A `long` deadline (+8 B) plus a separate `long` "indexed-at" field (+8 B). | `int` deadline in ticks (**fits in existing padding: still 32 B**) plus one intrusive ref → **40 B**. Measured, see §3.1. |
| **Near-zero cost for unused features** | Always reading the clock, always allocating events, always touching the index. | Clock read only when the node has a deadline. Event work only when listeners exist (one volatile null check). Index work only for nodes with a TTL. |
| **Atomic compute family** | Wrapping the map (Caffeine style) and checking expiry outside the bin lock, which races. | Expiry is checked **inside** the bin lock in `putVal`/`compute*`/`replaceNode`. This is the main reason to fork rather than wrap. |

Rule of thumb: **reads observe, writes and maintenance mutate.** Anything that makes a read mutate, or makes a write take a global lock, gives up the reason to build on CHM.

---

## 2. What other caches do (and what we take)

Verified against source:
- **Coherence**: CE `26.1.0-0-0` (`SESSION-TRANSCRIPT.md` §16).
- **Valkey**: tag `9.2.0`; files `src/expire.c`, `src/db.c`, `src/server.c`, `src/vset.c`, `src/module.c`.
- **Hazelcast**: tag `v5.7.0`; packages `map/impl/recordstore/expiry`, `internal/eviction`, `map/impl/eviction`, `spi/impl/eventservice`.
- **Caffeine**: tag `v3.3.1`; `TimerWheel`, `BoundedLocalCache`, `Pacer`.
- **Apache Ignite**: tag `2.18.0`; `GridCacheTtlManager`, `GridCacheSharedTtlCleanupManager`, `IgniteCacheOffheapManagerImpl`, `GridCacheMapEntry`, `IgniteSystemProperties`.
- **Netty**: tag `netty-4.2.21.Final`; `HashedWheelTimer`.

Guava and Kafka are **from documentation and memory, not re-verified**.

| System | Expiry mechanism | Notable tricks | Taken here? |
|---|---|---|---|
| **Coherence `LocalCache`** | Per-entry absolute deadline. Index of 256 ms buckets (`SparseArray` from time to key set). Lazy check on read. Batch `evict()` triggered by operations, gated by `m_lNextFlush` (at most once per 256 ms). No threads. | Deadline rounded with `& ~0xFF`. Expiry event = `ENTRY_DELETED` with `isSynthetic() && isExpired()`. Listeners run **synchronously while holding the cache monitor**. | Buckets, the operation-triggered gated flush, the no-thread model and the event shape: **yes**. Global monitor and firing under it: **no** (§1, §7). |
| **Coherence partitioned** | A scheduled `EvictionTask` on the service pool runs at the next expiry (≥ 250 ms apart). | A proactive timer. | **No** (R5). Instead, an explicit `expireNow()` hook lets *users* schedule it (§5.4). |
| **Valkey 9.2** (Redis fork), keys | The expire time is an **optional field inside the object** (`hasexpire` bit; `objectSetExpire` reallocates the object the first time a TTL is set). A second hash table, `db->expires`, holds pointers to **only the objects that have a TTL**. Lazy: `lookupKey` → `expireIfNeeded`. Active: `activeExpireCycle` walks `db->expires` with a **saved, resumable scan cursor** (not random sampling). 20 keys per loop; repeat while > 10 % of sampled keys were expired; time checked every 16 loops. A fast cycle (1000 µs, from `beforeSleep`) runs only if the last cycle hit its time cap or the stale estimate (an EWMA) is high. A slow cycle uses 25 % of each `hz` tick. | (1) Only TTL entries pay for the TTL. (2) **Read-only replicas hide expired keys without deleting them** (`KEY_EXPIRED` without delete); the primary deletes on read because it is single-threaded. (3) **Time is frozen per command** (`cmd_time_snapshot`), so a key cannot expire in the middle of one operation. (4) A write with an already-past TTL **does not insert**, and deletes any existing key with an `expired` event (`checkAlreadyExpired`). (5) Synchronous module notifications must not write; writes go into `VM_AddPostNotificationJob`, which runs **after** the notification, and nested notifications are opt-in. (6) Metrics: expired count, stale %, how often the time cap was hit. | (1) yes, and it supports `TimedNode` (§3.1). (2) **yes**, our read rule is exactly the replica rule. (3) **yes**, one clock read per operation (§3.2). (4) **yes** (§6.1, §7.2). (5) **yes**, the shape of delivery mode B plus a flattening queue (§7.3). (6) yes (§5.6). |
| **Valkey 9.2**, hash-field TTL (`vset.c`) | A newer per-field expiry index: **time buckets** keyed by bucket end time in a radix tree, rounded **up**. Granularity adapts from **16 ms to 8192 ms**. A bucket's encoding grows single → sorted vector (≤ 127) → hashtable, and dense buckets split. Expired fields are reclaimed with a per-key cap (`max_entries`), and `hexpired` events are batched per key. | Valkey uses scans for old-style key expiry but chose **time buckets** for its newest TTL feature. Up-rounding and coarse buckets in the 16 ms–8 s range match R3. | Supports the wheel choice and 268 ms ticks. The radix tree is not taken: it is single-threaded and sorted, while ours must be lock-free. |
| **Hazelcast 5.7 IMap** | TTL/max-idle metadata lives **outside the record**, in a separate, lazily created `ConcurrentHashMap<key, ExpiryMetadataImpl>` (`ExpirySystemImpl.expireTimeByKey`). The metadata is 4 `int`s: ttl, maxIdle, lastUpdate and a volatile expirationTime. `isEmpty()` short-circuits every check when no TTL was ever set. Lazy: `get` → `evictIfExpired` removes the entry and publishes EXPIRED (safe because one partition thread owns the store). Background `ClearExpiredRecordsTask`: scheduled **only after the first TTL write** (a CAS gate in `ExpirationManager.scheduleExpirationTask`); runs every **5 s**; scans max(100, **10 %**) of the TTL keys per partition, in batches of **16**, with a **1 ms** time cap, through a **resumable iterator over the side CHM**; one run at a time (`singleRunPermit` CAS); a partition is not re-cleaned within 1 s. | (1) Timestamps are `int` **seconds since a fixed epoch (2018-01-01)**, with `Integer.MAX_VALUE` meaning never; out-of-range values saturate (`TimeStripUtil`). (2) The event type is chosen by an `ExpiryReason` (TTL / MAX_IDLE → EXPIRED, otherwise EVICTED) and published **only if `hasEventRegistration`**. (3) Events are delivered on a **`StripedExecutor` with order key = `key.hashCode()`**, so per-key order holds; the queue is bounded, `offer` has a timeout, and rejections are counted. | (1) **yes**, `int` ticks with saturation (§3.2). (2) yes, `Cause` and the no-listener fast path (§7.4). (3) **yes**, the specification of mode C (§7.3). The side table is **not taken**: every read of a TTL map does a second hash lookup, and it costs ≈ 64 B per TTL entry vs our 8 B (§4.0). Deleting on read is not taken: we have no single owner thread. |
| **Apache Ignite 2.18** | JCache `ExpiryPolicy` per cache or per operation (`withExpiryPolicy`). **Index: a sorted B+tree, `PendingEntriesTree`, keyed by (cacheId, expireTime, link)**, in off-heap page memory. **Every TTL update removes the old row and inserts a new one** (`updatePendingEntries`), O(log n) twice. An on-heap `ConcurrentSkipListSet` is used **only for near caches**. Cleanup: **one shared `ttl-cleanup-worker` thread** for all caches; **1000 entries per cache per pass**; it sleeps **500 ms** when nothing remains. When a cache has nothing due, the next check is postponed by 500 ms (`nextCleanTime`, `IGNITE_UNWIND_THROTTLING_TIMEOUT`). A volatile `hasPendingEntries` flag skips idle caches. Each **user operation also expires a small batch** (`IGNITE_TTL_EXPIRE_BATCH_SIZE`, documented default 5). | (1) The expiry closure **re-checks the expire time under the entry lock** (`onTtlExpired`: `expireTime > 0 && expireTime <= now`, else return false). (2) `EVT_CACHE_OBJECT_EXPIRED` is recorded only if `events().isRecordable(...)`. (3) There are two budgets: big for the worker, tiny per user operation. | (1) **yes**, the same validate-under-lock rule (§4.4). (2) yes, the no-listener fast path (§7.4). (3) **yes**, offered as a tuning preset (§5.3). The sorted index with remove+insert per update: **no**. That is exactly the write-path cost that re-file-on-drain avoids. Background thread: no (R5). |
| **Caffeine 3.3** | Fixed TTL: write-order deque (insertion order = deadline order, so peek the head). Variable TTL: **hierarchical `TimerWheel`**: 5 levels with spans 2³⁰ ns (1.07 s), 1.14 min, 1.22 h, 1.63 d, 6.5 d, and 64/64/32/4/1 buckets (**165 lists in total**). The lists are **intrusive doubly linked lists, owned by the maintenance thread** under `evictionLock` (no CAS inside the wheel). Writers only append to a bounded MPSC **write buffer**; the maintenance thread replays it into the wheel. `advance(now, limit)`: due entries are expired; entries **not yet due are re-filed** (`schedule(node)`), which is how the levels cascade. If `limit` is hit, `nanos` is **rewound** so the next call resumes. `EXPIRATION_THRESHOLD = 1000` per cycle. A 4-state `drainStatus` (IDLE / REQUIRED / PROCESSING_TO_IDLE / PROCESSING_TO_REQUIRED); maintenance is claimed with `evictionLock.tryLock()`. | (1) **`evictEntry` validates by key**: `data.computeIfPresent(key, (k, n) -> n != node ? n : …)`, re-checks `hasExpired` inside, and "resurrects" the entry if it is not expired. (2) **Reads**: read the ticker on every read when expiry is on; an expired hit returns null and calls `scheduleDrainBuffers()`; **a miss triggers maintenance only if `drainStatus == REQUIRED`**. (3) **Prompt expiry without owning threads**: a user-supplied `Scheduler` plus `Pacer`, which schedules one task at `timerWheel.getExpirationDelay()` and coalesces requests within a 1.07 s tolerance. (4) The eviction listener runs **synchronously inside `computeIfPresent`**, under the bin lock; the removal listener runs **asynchronously on the executor, with no ordering guarantee**. (5) If the write buffer is full, the writer runs maintenance itself (backpressure). | (1) **yes**, already §4.4. (2) **yes**, the read rules in §5.2. (3) **yes**, the new `ExpiryScheduler` (§5.4). (4) These are our modes A and C; ours adds per-key order (§7.3). The **owned wheel plus lock-free hand-off** structure: **yes, adopted (§4.1)**. Hierarchical levels: phase 3 (§4.3). |
| **Guava `CacheBuilder`** | Segmented. Expiry cleanup during writes and **every 64th read** (when writes are rare). No threads. | Amortized cleanup on caller threads, with read-triggered cleanup made rare. | Superseded by Caffeine's `drainStatus == REQUIRED` read rule (§5.2). |
| **Netty 4.2 `HashedWheelTimer`** | Single-level wheel; defaults **512 slots × 100 ms**. Producers only `add` to an **MPSC queue**. **One worker thread owns the buckets**: plain doubly linked lists with no synchronization. Each tick it moves at most **100 000** queued timeouts into buckets, then expires the current bucket. A timeout further out than one revolution keeps a `remainingRounds` counter that is **decremented** each pass; it is **not re-filed**, and its deadline is **immutable** (to reschedule, cancel and create a new one). A timeout whose deadline is already past goes into the current bucket (`Math.max(calculated, tick)`). Cancellation is a state CAS plus an MPSC `cancelledTimeouts` queue; the worker unlinks it later. | (1) **Separate a lock-free hand-off from a single-owner wheel**: the wheel itself needs no atomics. (2) A **cap on transfers per tick**. (3) Deferred cancellation. | (1) **yes**, the §4.1 structure. (2) yes, transfers count against the drain budget (§5.3). (3) Equivalent to our "removal does nothing to the index". `remainingRounds` is not used: our deadlines are mutable, so re-file (as Caffeine does) is the right tool. |

### 2.1 What reading the Valkey and Hazelcast source changed

| Topic | Before (from memory) | After (from source) | Effect on this design |
|---|---|---|---|
| How the active cycle finds expired keys | Redis "samples random keys" | Valkey uses a **resumable cursor scan** of a TTL-only table. Hazelcast uses a **resumable iterator** over a TTL-only side CHM. | Both walk **all** TTL entries to find the due ones. The cost is proportional to the TTL population, not to the number due. The wheel visits only the due slots. This is the main argument for the wheel (§4.0). |
| Where the deadline lives | Hazelcast stores `int` timestamps in the record | Hazelcast 5.x moved them **out** to a side map (≈ 64 B per TTL entry, plus a second lookup on reads). Valkey keeps them **in** the object, optionally, at 8 B. | The in-node `int` (0 B) is cheaper than both. Valkey's optional field is precedent for `TimedNode` (§3.1). |
| Budget numbers | "~1 K nodes or a time budget" | Both use a **1 ms** cap (Valkey fast cycle 1000 µs, Hazelcast 1 ms). Both check the clock **every 16 items**, not on every item. | §5.3 now uses a dual budget: 1 ms, checked every 16 nodes, plus a node cap. |
| Reads and deletion | Both delete expired entries on read | Each does so only because **one thread owns the data**. Valkey's read-only replicas hide expired keys without deleting them. | Confirms §1/§5.1: in a concurrent map, reads must only hide. |
| Consistent time within an operation | not considered | Valkey freezes time per command (`cmd_time_snapshot`). | One `nowTick` per operation and per drain (§3.2). |
| A write with a TTL that is already past | not considered | Valkey: no insert; delete the existing key with an `expired` event. | New rule in §6.1 and §7.2. |
| Listeners that write | "mode B allows it" | Valkey forbids writes in synchronous callbacks and provides post-notification jobs; nested notifications are opt-in. | Mode B gains a **per-thread flattening queue**: events from a listener's own writes are delivered after it returns, never nested (§7.3). |
| Asynchronous delivery | "K serial queues by key hash" | Hazelcast does exactly this: `StripedExecutor`, order key = key hash, bounded queue, `offer` with timeout, rejection counter. | Mode C is specified to match (§7.3). |
| Starting maintenance | — | Hazelcast schedules its task only after the first TTL write. | Same as our lazily created `wheel` (§3.3). |

### 2.2 What reading the Caffeine, Ignite and Netty source changed

| Topic | Before | After (from source) | Effect on this design |
|---|---|---|---|
| **Wheel structure** | Every slot holds S padded, CAS-striped stacks | **Both Netty and Caffeine keep the wheel single-owner** (plain lists, no atomics) and give writers only a lock-free hand-off: Netty's MPSC queue, Caffeine's MPSC write buffer. | **Redesigned (§4.1):** S padded **intake stacks** for the whole map, plus a **drainer-owned** wheel of plain singly linked slot lists. Writers still pay one CAS. Index memory drops from up to N × S padded heads (4096 × 64 × 64 B ≈ 16 MB if every slot is touched) to ≈ 8 KB of intake heads plus 16 KB of slot references. Draining a slot no longer has to visit S stripes. |
| Where "re-file on drain" comes from | Netty | Netty uses an immutable deadline plus `remainingRounds`. **Caffeine** re-files entries that are not yet due (`expire` → `schedule`). | Attribution fixed. The technique is unchanged. |
| Ignite's index | "skip list on heap" | The main store uses the off-heap **B+tree** `PendingEntriesTree`, with remove+insert on **every** TTL update. The skip list is only for near caches. | Corrected. It strengthens the argument against sorted indexes (§1). |
| Validating by key | Our own idea | Caffeine (`computeIfPresent`, then resurrect if not expired) and Ignite (`onTtlExpired` re-checks under the entry lock) both do it. | §4.4 is standard practice. Caffeine checks node *identity* because its node is CHM's *value*, which CHM never copies. We live inside CHM's `Node`, which `transfer` does copy, so we must match by *key*. This is the fork's extra cost, and it is now explained in §4.4. |
| Budget size | 4096 nodes | Caffeine uses 1000 per cycle; Ignite's worker 1000 per pass and 5 per user operation. | Node cap set to **1024**. A "smooth" preset (8 per call) is documented (§5.3). |
| Read-triggered maintenance | Optional, from reads that already read the clock | Caffeine: an expired hit triggers maintenance; a miss triggers it only if `drainStatus == REQUIRED`. | Adopted as the read rule. `drainBusy` becomes a 3-state `drainStatus` (§5.2). |
| Timely expiry in idle maps | Only manual `expireNow()` | Caffeine's `Scheduler` + `Pacer`, driven by `getExpirationDelay()`, coalesced within 1.07 s. | **New `ExpiryScheduler` and `nextExpiryDelay()` (§5.4).** This fixes the "idle map reports expiry late" caveat without the map owning a thread. |
| Listener precedents | — | Caffeine: synchronous eviction listener inside `computeIfPresent` (= our A); asynchronous removal listener **without ordering** (weaker than our C). | Confirms A as opt-in. Our C (per-key order, as Hazelcast does) is the stronger choice. |

---

## 3. Data model changes in `Node`

### 3.1 New fields and their cost

```java
static class Node<K,V> implements Map.Entry<K,V> {
    final int hash;
    final K key;
    volatile V val;
    volatile Node<K,V> next;
    volatile int deadline;          // NEW: expiry tick; 0 = never expires
    volatile Node<K,V> nextExpiry;  // NEW: intrusive link in an expiry-wheel stack; null = not indexed
}
```

Object sizes measured on JDK 25.0.5 with `Unsafe` field offsets (`scratchpad/layout/NodeLayout.java`):

| Layout | Default (compressed oops, 12 B header) | `-XX:+UseCompactObjectHeaders` |
|---|---|---|
| Current `Node` | 32 B | 24 B |
| + `int deadline` | **32 B (free: fills alignment padding)** | 32 B |
| + `int deadline` + `nextExpiry` ref | **40 B** | 32 B |

- A `long` nanosecond deadline would cost the same as the int + ref combination while giving no index. That is why the deadline is stored in **int ticks**.
- To make maps that never use TTLs pay nothing, a `TimedNode extends Node` could hold both fields and plain `Node` would stay 32 B. The cost is a type check on every expiry check, and every node-creation site (`putVal`, `computeIfAbsent`, `compute`, `merge`, `transfer`, treeify/untreeify, `readObject`) would have to pick the class.
  - **Precedent:** Valkey 9.2 does exactly this. The expire field is present only when the `hasexpire` bit is set. Setting the first TTL on an existing key **reallocates the object and fixes up the table pointer** (`setExpire` → `objectSetExpire`).
  - **The CHM equivalent:** when a TTL is set on an existing plain `Node`, replace it in its chain with a `TimedNode` copy, under the bin lock. This is safe for readers for the same reason `transfer`'s copies are: readers may still see the old node, and the drain validates by key (§4.4).
  - **Recommendation:** start with the fields in `Node` (+8 B); use the benchmarks to decide whether `TimedNode` is worth the complexity.
- `TreeNode extends Node` inherits both fields. `ForwardingNode`, `ReservationNode` and `TreeBin` carry `hash < 0` and never have a deadline.

### 3.2 Time representation: ticks

```
TICK_SHIFT = 28                       // 2^28 ns ≈ 268 ms per tick (close to Coherence's 256 ms)
origin     = System.nanoTime()        // per map, at construction
tick(t)    = (int) ((t - origin) >>> TICK_SHIFT) + 1     // +1 so tick 0 is reserved for "never"
```

- **Monotonic clock** (`nanoTime`), immune to wall-clock jumps, unlike `currentTimeMillis`, which Coherence uses.
- A shift instead of a division.
- Int range: 2³¹ × 268 ms ≈ **18 years** from map creation. Larger TTLs **saturate** to "never", as Hazelcast's `TimeStripUtil.stripBaseTime` saturates to `Integer.MAX_VALUE`. Hazelcast needs a fixed epoch (2018-01-01) and the wall clock because values cross the cluster. A local map can use a per-map `nanoTime` origin.
- **One clock read per operation.** Each write, `compute*` and drain reads the ticker **once** and uses that `nowTick` both for every expiry check it makes and for the new deadline it computes.
  - A drain likewise uses one `nowTick` for its whole run.
  - This is Valkey's `cmd_time_snapshot` rule: a key cannot expire partway through an operation.
  - It also halves clock reads on the write path.
- **Rounding is always up**: `deadlineTick = ceil((now + ttl) / tick)`. An entry is never considered expired *before* its TTL, and at most ~268 ms *after*. Coherence rounds down in its batch path, so entries can expire up to ~255 ms early; we choose the opposite on purpose.
- An entry is expired **iff `deadline != 0 && nowTick >= deadline`**.
- The clock goes through a `Ticker`, held in a `final` field and defaulting to `System::nanoTime`. Tests inject a manual ticker. The call site is monomorphic per map instance class, so it inlines.

### 3.3 Map-level fields

```java
final long expiryOrigin;            // nanoTime at construction
final int  defaultTtlTicks;         // 0 = no default expiry
final Ticker ticker;
volatile ExpiryWheel wheel;         // lazily created on first TTL write (maps without TTLs pay nothing)
volatile int lastDrainedTick;       // maintenance gate (§5.2)
volatile int drainStatus;           // IDLE | PROCESSING | REQUIRED: single drainer + "backlog left" (§5.2)
volatile ListenerSupport listeners; // null = no listeners (§7)
final ExpiryScheduler scheduler;    // optional, user-supplied; null = purely lazy (§5.4)
```

---

### 3.4 Never-expiring entries mixed with expiring ones

| Question | Answer |
|---|---|
| How is "never" stored? | **`deadline == 0`.** Tick 0 is reserved for it: `tick()` adds 1, so no real deadline is ever 0. This is Hazelcast's `UNSET` / `Integer.MAX_VALUE` idea, and Coherence's `EXPIRY_NEVER`. |
| What does a never-expiring entry cost? | **Nothing extra.** It is never put in the intake or the wheel (`nextExpiry` stays `null`), cleanup never visits it, and the budget never counts it. Reads check `deadline != 0` first, so a read of a never-expiring entry **never reads the clock**. |
| How does an entry become never-expiring? | `put(k, v)` in a cache whose default TTL is "never"; `put(k, v, EXPIRY_NEVER)` in a cache that has a default TTL; `setTtl(k, EXPIRY_NEVER)`; or a TTL longer than the tick range (~18 years), which saturates to never. |
| Switching to never | `setTtl(k, NEVER)` or a `put` with NEVER writes `deadline = 0`. The node stays in its wheel slot until that slot is drained; the drain sees `deadline == 0` and drops it (clear, then re-check, §4.1). There is no write-path index work. |
| Switching from never to a TTL | Write `deadline`, then file the node into the intake: one CAS. |
| What the API reports | `getTtl(k)` returns `EXPIRY_NEVER`. Serialization writes a "never" marker instead of a remaining TTL. Events are the same as for any other entry. |
| Can never-expiring entries cost 0 B? | With the optional `TimedNode` (§3.1), they could be plain 32 B `Node`s while only expiring entries carry the extra fields. That is Valkey's optional `hasexpire` layout. |
| Limit | Ticks are counted from the map's creation, so a single map instance can run for about 18 years before the counter wraps. To lift it, compare wrap-safely (`nowTick - deadline >= 0`) and skip 0 on wrap. |

---

## 4. The expiry index: striped intake stacks feeding a drainer-owned hashed wheel

### 4.0 Alternatives considered

Three ways to find expired entries without a thread. Costs per TTL entry are for JDK 25 with compressed oops.

| Option | Used by | Write-path cost | Memory per TTL entry | Drain cost | How long after its deadline an idle map reports expiry |
|---|---|---|---|---|---|
| **S. Resumable scan of the CHM table** (no index) | Valkey keys (scans the TTL-only table), Hazelcast (scans the TTL-only side map) | **none** | **0 B** (in-node `int` only) | Proportional to **all** entries, since our table also holds non-TTL entries. Most visits find nothing due. | One full scan cycle, which grows with map size |
| **H. TTL-only side map** `CHM<K, meta>` | Hazelcast 5.7 | One extra CHM put/remove per TTL write | ≈ 64 B (32 B CHM node + 32 B metadata) | Proportional to the TTL population | One full scan cycle |
| **W. Intrusive striped intake + owned hashed wheel** (this design) | Netty (MPSC queue → owned wheel), Caffeine (write buffer → owned timer wheel), Coherence (locked buckets), Valkey `vset` (time buckets) | One CAS on a striped intake head | **8 B** (`nextExpiry`) | Proportional to **due entries**, plus one move per new filing, plus re-files | ≤ 1 tick past due, plus however long until the next gated call or scheduled run (§5.4) |
| **Q. Sorted index** (B+tree / skip list) | Ignite (`PendingEntriesTree`, remove+insert on every update) | O(log n), twice per update | 32–48 B + allocation | Proportional to due entries | ≤ 500 ms (worker) |
| **F. FIFO by write order** (fixed TTL only) | Caffeine `expireAfterWrite` | One tail append, a single hot spot unless striped | 16 B (prev/next) | O(1) per expired | — |

- **W is chosen.** Its work is proportional to what is actually due, and it reports expiry on time. Both matter for "scalable caches" (R3) and for the EXPIRED events the user wants (R6).
- **S is a viable fallback** with zero memory and zero write cost. It can serve as a cheap phase-1 path if the wheel slips:
  - a drain that walks bins from a saved index, like Valkey's cursor;
  - `Traverser` already handles `ForwardingNode`s during a resize.
- **H is dominated** for a single-process map. It costs a second lookup on reads, more memory, and still needs a scan.
- **Q is rejected:** O(log n) on every TTL write, plus an allocation.
- **F is not needed:** with 268 ms ticks, the wheel already gives O(1) per expired entry under a fixed TTL, without F's single-tail hot spot.

### 4.1 Structure (Netty/Caffeine split: lock-free hand-off, single-owner wheel)

```
intake: StripeHead[S]          S = power of two ≥ NCPU, padded like CounterCell (one per stripe, map-wide)
StripeHead: volatile Node head a Treiber stack linked through Node.nextExpiry      ← writers (CAS)
slots:  Node[N]                N = power of two (default 4096 → one revolution ≈ 18 min)  ← drainer only
slot  = deadlineTick & (N - 1) a plain singly linked list through the same Node.nextExpiry
```

- **One link field, one list at a time.** A node is in **exactly one** of: nowhere (`nextExpiry == null`), an intake stack, or a slot list. A private `END` sentinel terminates every list, so an indexed node always has a non-null `nextExpiry`.
- **File (writer):**
  1. Write `deadline` first.
  2. If `nextExpiry == null`, claim the node by CAS `null → END`, then push it onto `intake[getProbe() & (S-1)]`. This is the same probe `CounterCell` uses.
  3. Cost: one or two CASes on a stripe-local line. No allocation, and **no shared write to any slot**.
- **Intake transfer (drainer):**
  1. `getAndSet(head, null)` on each stripe detaches the whole stack in O(1).
  2. Each node goes into `slots[max(deadline, nowTick) & (N-1)]` with **plain writes**. A deadline that is already due lands in a slot processed in this same pass, as with Netty's `Math.max(calculated, tick)`.
  3. Transfers count against the drain budget. This is Netty's per-tick transfer cap.
- **The slots are touched only by the thread holding `drainStatus == PROCESSING`.** The release/acquire on `drainStatus` hands ownership from one drainer to the next, so the slot lists need no atomics. This is Caffeine's "wheel under `evictionLock`" without a lock object, and Netty's worker-owned buckets without a worker thread.
- **The intake cannot overflow.** It is intrusive, so it never allocates and never drops a filing. Caffeine's bounded write buffer can fill up and needs writer backpressure; this design cannot fill.
- **Clear, then re-check: the race rule for dropping a node.** When the drainer drops a node (TTL removed, entry removed, or a stale copy):
  1. it first sets `nextExpiry = null` (volatile);
  2. it then re-reads `deadline`;
  3. if the deadline is now non-zero, it re-claims the node (CAS `null → END`) and re-files it.

  A writer, in the opposite order, writes `deadline` and then checks `nextExpiry`. This Dekker-style ordering guarantees that at least one side sees the other's write, and the CAS guarantees at most one of them files the node. So a node with a deadline can never be left unindexed.
- **Memory:** S padded heads (64 × 128 B ≈ 8 KB) plus N references (4096 × 4 B = 16 KB), plus 8 B per node.
- **The owned slots give cheap queries.** `nextExpiryDelay()` scans forward from `lastDrainedTick` to the first non-empty slot; a min-slot hint keeps that short. This feeds the scheduler (§5.4), as Caffeine's `getExpirationDelay()` feeds `Pacer`.

### 4.2 What writes do to the index (re-file on drain)

| Event | Index action |
|---|---|
| Insert with TTL | Set `deadline`, file into `slot(deadline)`. |
| Update that **extends** the deadline (the normal expire-after-write case) | Write the new `deadline` only. **Don't move the node.** The drain of the old slot finds that it isn't due yet and re-files it. |
| Update that **shortens** the deadline (explicit smaller TTL) | Write `deadline`. If the node is already indexed in a later slot, *reads still hide it on time* (logical expiry is exact). Only the physical removal and the EXPIRED event are delayed until the old slot drains. Bounded, documented. |
| Update that removes the TTL (`deadline = 0`) | Write `0`. The drain discards the reference. |
| Remove (explicit, or expiry) | Nothing. The stale reference is discarded by the drain. |

Moving nodes between buckets on every update would put index work on the write path:
- Coherence's `registerExpiry` does this under its global monitor.
- Ignite's `updatePendingEntries` does a B+tree remove plus insert.
- Caffeine's `reschedule` does it, but only inside its owned maintenance.

Here the wheel is owned by the drainer, so a writer *cannot* move a node. **Re-file on drain** is the technique Caffeine's `TimerWheel.expire` uses: a node found not yet due is re-scheduled. It turns the move into nothing on the write path and one extra visit at drain time. Netty's alternative, an immutable deadline plus `remainingRounds`, doesn't fit, because our deadlines change on every update.

**Memory note.** An explicitly removed node stays reachable from the wheel until its slot drains, at most one revolution or its TTL. Its key and value are retained until then. This is bounded and acceptable. If it ever matters, the remover could clear the removed node's `val` once no traverser can still read it. That is not proposed, because concurrent iterators may still be reading the node.

### 4.3 Entries beyond one revolution

A slot is visited once per revolution (N × 268 ms). A node whose deadline is further out is simply re-filed into the same slot each time. A 1 h TTL is visited ~3 times; a 1-day TTL ~80 times; each visit is O(1).

**Hierarchical option (phase 3), Caffeine's `TimerWheel` scheme in ticks:**
- **Level 0:** 256 × 1 tick (≈ 69 s).
- **Level 1:** 64 × 256 ticks (≈ 73 min).
- **Level 2:** 64 × 16 384 ticks (≈ 78 h).
- **Level 3:** one overflow list.

That is 385 lists in total. Each node is visited at most once per level, and the cascade is just "re-file on drain". Because the wheel is now drainer-owned plain lists (§4.1), this is a local change inside `ExpiryWheel`, not a concurrency redesign. **Start single-level**, keep N configurable, and switch if metrics show re-files dominating (§5.6).

### 4.4 Validating by key (surviving resize and treeify)

`transfer()`, `treeifyBin` and `untreeify` **create new node objects**; `transfer` copies everything except the reused `lastRun` tail. A reference in the wheel can therefore point at an old copy that is no longer in the table. The drain therefore never trusts node identity:

```
for each node r detached from the slot:
    d = r.deadline
    if d == 0                         -> drop (TTL removed)
    if d > nowTick (not yet due)      -> clear r.nextExpiry; re-file r (or its live copy, see below)
    else                              -> expireKey(r.key, r.hash)   // locks the bin, re-checks
expireKey(k, h):
    lock bin(h); find live node n for k
    if n != null && n.deadline != 0 && nowTick >= n.deadline:
        unlink n; addCount(-1); collect EXPIRED event (k, n.val)
    else if n != null && n != r && n.nextExpiry == null && n.deadline != 0:
        file n                         // the live copy made by transfer/treeify was never indexed
```

- **Precedent.** Caffeine's `evictEntry` (`data.computeIfPresent(key, …)`, re-check `hasExpired`, resurrect if not expired) and Ignite's `onTtlExpired` (re-check `expireTime` under the entry lock) both remove only after re-validating under the lock.
  - Caffeine can compare node **identity** (`n != node`) because its node is CHM's **value**, and CHM never copies values.
  - Our node is CHM's own `Node`, which `transfer` and treeify copy, so we must match by **key**. That is the price of forking instead of wrapping, and it is paid only in the drain.
- **Exactly-once expiry events.** Only the thread that unlinks the node under the bin lock emits EXPIRED. That can be the drainer or a writer (§5.1). Any other path finds the node gone or not expired.
- **Lost-copy safety.** Copies made by `transfer` start with `nextExpiry == null` and get filed when their old reference is drained.
- **Recommended for phase 2:** copy `nextExpiry` membership in `transfer` by filing the copies directly, to avoid the key lookup. Correctness does not depend on it.

---

## 5. When expired entries are hidden, removed, and reported

### 5.1 Who does what

| Path | Expired node found | Action |
|---|---|---|
| `get`, `containsKey`, `getOrDefault`, `TreeBin.find`, `ForwardingNode.find` | yes | **Return absent. Don't lock, don't remove.** |
| Traversers: iterators, `forEach`, `reduce*`/`search*`, `containsValue`, views, `toString`, `equals`/`hashCode` | yes | **Skip.** |
| `putVal` / `putIfAbsent` / `replace` / `remove(k,v)` / `compute*` / `merge`: already **inside the bin lock** | yes | **Remove it here**: unlink, `addCount(-1)`, emit EXPIRED. Then continue as if the key were absent: `putIfAbsent` inserts (INSERTED), `replace` does nothing, `compute` sees `null`, `computeIfPresent` does nothing, `merge` inserts. The expiry event is ordered before the write's own event (same lock). |
| Maintenance drain (§5.2) | yes | `expireKey` as in §4.4. |

Per bin, CHM's `putVal` only walks the chain up to the matching key. It does not sweep other expired nodes in the same bin. Sweeping the whole bin while holding the lock is a cheap optional extra (bins average under 1 node), so do it.

### 5.2 Maintenance without threads: the gated single drainer

```
maybeDrain(nowTick):                                    // cheap, inlined
    s = drainStatus                                     // opaque read; written only by drainers
    if (wheel == null || s == PROCESSING) return
    if ((s == REQUIRED || nowTick > lastDrainedTick) && CAS(drainStatus, s, PROCESSING)) {
        boolean done = false;
        try { done = drain(nowTick, budget) }           // transfer intake, then due slots
        finally { drainStatus = done ? IDLE : REQUIRED  // release: hands the wheel to the next drainer
                  if (!done || scheduler != null) pace() }   // §5.4
    }
```

This is a simplified version of Caffeine's 4-state `drainStatus`. Writers never write the status unless they win the drain, so it adds no shared write to the hot path. Caffeine's `scheduleAfterWrite` CASes `IDLE → REQUIRED` on writes; we can skip that because the tick gate already says when work is due.

| Caller | When it calls `maybeDrain` |
|---|---|
| Every write with TTLs in use | Always. It already has `nowTick` (§3.2). |
| `get` hit on a **live** entry | **Never.** Zero added cost on the hottest path. |
| `get` hit on an **expired** entry | Yes. It already read the clock. Caffeine does the same: an expired hit returns null and calls `scheduleDrainBuffers()`. |
| `get` **miss** | Only if `drainStatus == REQUIRED`: one opaque read, and the clock is read only then. This is Caffeine's miss rule. Benchmark it in `getMiss` (§9). |
| `size`, `isEmpty`, iteration start | Gated, as above. |

- **At most one drainer at a time.** Others never wait; they skip.
- `lastDrainedTick` advances only when every slot up to `nowTick` has been fully drained, so a drain interrupted by its budget resumes on the very next gated call, even within the same tick.
  - This is Valkey's `timelimit_exit` rule: a fast cycle runs only if the previous cycle hit its time cap.
  - Valkey needs a stale-percentage estimate (an EWMA) to guess whether work is pending. The wheel **knows** exactly which slots are due, so no estimate is needed.
- Hazelcast's `singleRunPermit` CAS and its "only schedule after the first TTL write" gate are the same pattern as `drainStatus` and the lazily created `wheel`.
- Caffeine's `TimerWheel.advance` rewinds `nanos` when `limit` is hit. Ignite postpones its next cleanup by 500 ms when nothing was due. `lastDrainedTick` + `REQUIRED` does both: incomplete work resumes on the next call, and a fully drained wheel is not looked at again until the tick advances.

### 5.3 Bounded work per call (dual budget, as in Valkey, Hazelcast, Caffeine and Ignite)

The drain stops at whichever limit comes first:
- **Time:** 1 ms by default. Valkey's fast cycle uses 1000 µs and Hazelcast's scan uses 1 ms.
  - The clock is read **only every 16 nodes**, the interval both systems use (Valkey `iteration & 0xf`, Hazelcast `MAX_SAMPLE_AT_A_TIME = 16`), so the budget check itself stays cheap.
- **Nodes:** a cap on nodes visited, **1024** by default, so the budget still holds if the ticker is a manual test clock.
  - It counts intake transfers, re-files and expiries.
  - It is close to Caffeine's `EXPIRATION_THRESHOLD = 1000` and Ignite's 1000 per worker pass.

Both limits are configurable. Two presets:

| Preset | Budget | Behaviour | Precedent |
|---|---|---|---|
| **Batch** (default) | 1 ms / 1024 nodes | About one unlucky caller per tick pays up to ~1 ms; the backlog clears quickly. | Caffeine, Valkey fast cycle, Hazelcast |
| **Smooth** | 8 nodes | While `REQUIRED` is set, every write pays a few node visits. The worst-case added latency is tiny, but a burst takes longer to clear. | Ignite's per-operation batch of 5 |
- **The cost:** the unlucky caller pays at most ~1 ms, not "expire 5 M entries at the 1-hour mark". The rest continues on the next gated calls.
- **Collect, then remove:** expired candidates are found in a batch of 16 and then removed, as Hazelcast's `findExpiredKeys` / `evictExpiredKeys` do. Each removal takes only its own bin lock.
- **No skipping of locked bins:** Hazelcast skips user-locked keys because those locks can be held for a long time. CHM bin monitors are held only for the length of one operation, so the drainer simply waits for them.

Events collected during a drain are dispatched **after** each bin lock is released (§7), so the budget covers only map work.

### 5.4 Explicit maintenance hooks (no threads, user-scheduled)

```java
public int expireNow();            // drain everything due; returns count expired (Coherence evict(), Caffeine cleanUp())
public int expireNow(int budget);  // bounded variant
```

Apps that need timely EXPIRED events in idle maps can call it from their own `ScheduledExecutorService`. The map itself still creates no threads (R5).

**Optional paced scheduling** (Caffeine `Scheduler` + `Pacer`):

```java
public long nextExpiryDelay(TimeUnit unit);   // time until the earliest non-empty due slot; Long.MAX_VALUE if none

@FunctionalInterface
public interface ExpiryScheduler {            // user-supplied: their threads, not ours (R5)
    Future<?> schedule(Runnable task, long delay, TimeUnit unit);
    static ExpiryScheduler of(ScheduledExecutorService ses) { return ses::schedule; }
}
```

- **Supplying one is optional:** at construction, or through the builder. Without one, the map is purely lazy, as today.
- **`pace()`** is called only by the drainer at the end of a drain, so it needs no synchronization of its own. Caffeine likewise touches `Pacer` only under `evictionLock`. It works like this:
  1. compute `d = nextExpiryDelay()`, or "now" if the drain ended with `REQUIRED`;
  2. if a task is already scheduled no later than `d + tolerance`, do nothing;
  3. otherwise cancel that task and schedule `expireNow(budget)` at `max(d, tolerance)`.
- **Tolerance:** default 1 s, configurable down to 1 tick. Caffeine's `Pacer.TOLERANCE` is 2³⁰ ns ≈ 1.07 s. The tolerance coalesces requests, so a busy map does not re-schedule on every drain.
- **The result:** in an idle map, EXPIRED events arrive within about one tick plus the tolerance of their deadline, instead of "at the next write". This addresses the main lazy-expiry caveat in §5.5 for users who want it.

### 5.5 What "lazy" means for users (document this)

- **Visibility:** an entry is never hidden before its deadline. Without a timekeeper, visibility is exact to tick rounding. With one (§12.1), an expired entry can stay visible up to one cached-clock interval (~34 ms) longer, more if the thread stalls.
- **EXPIRED events are emitted when the entry is physically removed**: on the next write to its bin, the next drain, or `expireNow()`. Without an `ExpiryScheduler`, that can be much later than the deadline in an idle map. With one (§5.4), it is within about one tick plus the tolerance. Redis/Valkey document the same caveat for keyspace `expired` notifications, and Valkey's code emits them from the delete path (`deleteExpiredKeyAndPropagate`), and Coherence `LocalCache` behaves the same way.
- **`size()` / `mappingCount()` include expired entries not yet removed.** `size()` calls `maybeDrain` first, as Coherence calls `evict()` in `size()`, so it is usually close. Like CHM's size under concurrency, it is an estimate.
- **Hazelcast differs:** it fires EXPIRED on the read that discovers an expired entry. This map cannot (reads never lock). The event for a hidden entry comes from the next write to that bin, a drain, or `expireNow()`.

### 5.6 Metrics (Valkey's `INFO` fields as precedent)

These are cheap counters, kept in `CounterCell`-style striped longs or written only by the single drainer:
- `expiredCount`: like `stat_expiredkeys`.
- `drainRuns`.
- `drainBudgetExhausted`: like `stat_expired_time_cap_reached_count`. If it keeps rising, `expireNow()` scheduling or a larger budget is needed.
- `pendingDueEstimate`: nodes left in slots ≤ `nowTick` when a drain stopped.
- `rejectedEvents`: mode C/D queue-full rejections (D8).

### 5.7 Index compaction (added 2026-11-26, after the long run)

Removing an entry does not unlink its node from the wheel. The slot lists are singly linked and only the drainer touches them, so a writer cannot unlink a node there. A removed node therefore stays indexed, holding its key and value, until its deadline comes round. Under put/remove churn with long TTLs the index grows with removal rate × TTL. At 7 M removals/s with a 1 h TTL, a 2 GB heap fills in seconds; the long run found this (§10.8).

**What the drainer does:**
- It keeps `indexed`, a count of the nodes in slots and in the overdue list. Only the drainer writes it, so writers pay nothing for it.
- At the end of each drain, a sweep starts if `indexed > 2 × size + max(slots, 4096)`.
- The sweep walks every slot, one budgeted step per drain (the same node and time budgets as the walk). While it is unfinished, the drain status stays REQUIRED.
- It unlinks a node when:
  - the node has no deadline (handled as in `unindex`, so a deadline set meanwhile re-files it);
  - its key is absent from the table;
  - its key maps to another node that is indexed itself;
  - its key maps to another node that has no deadline.
- It keeps live nodes, and originals that stand in for an unindexed copy made by `transfer` or `treeify`. For those, `findNode` returns an unindexed copy with a deadline; `expireKey` resolves them by key when they come due.

**Safety:**
- A node judged garbage is unreachable from the current table: removed nodes are never relinked, and writers reach copies, not originals. So it can never be re-filed.
- A racing write that gives a key's node a deadline files that node itself (`afterWrite`).
- The checks are conservative. The only thing that can go wrong is that some garbage survives until the next sweep.

**Cost:** one sweep costs O(index + slots), and starts only after at least `size + max(slots, 4096)` garbage nodes. That makes it O(1) amortized per removal.

**Tests:**
- `putRemoveChurnWithLongTtlKeepsTheIndexBounded`: 2 M put+remove with a 1 h TTL; the index stays below about 4 × size.
- `compactionKeepsLiveEntriesAndTheirStandInsAfterResize`: uses scrambled keys so resizes really copy nodes. Every live entry must still expire after sweeps.
- Both tests fail with compaction disabled. The second also fails when stand-ins are dropped (4 282 of 5 000 expire).

**Compaction credit (added 2026-11-28, after the stress test, §10.12).** With all 8 hardware threads doing put+remove at full speed (about 10 M/s), one sweep never finished and the index grew to 76 M nodes for 10 k entries. Entries with the same TTL all go to the head of one slot. A sweep step inside that slot resumes near the head, and with more than `nodeBudget` arrivals per drain it never reaches the end of the slot. The fix: every node the intake moves into the wheel adds 2 to `compactCredit`, and the next compaction step may visit that many nodes beyond `nodeBudget`, ignoring the time budget for them. Compaction then always does at least twice the inflow, so a sweep finishes. The extra work is of the same order as the intake transfer, which was never budgeted; the amortized cost per removal is unchanged.

### 5.8 Intake back-pressure (added 2026-11-28)

The intake is a set of lock-free stacks (one per stripe, up to 64) that writers push onto and the single drainer empties. If writers push faster than one drainer can file nodes, the intake grows without bound; the stress test reached an OutOfMemoryError within 2 s with 7 writers and one drainer. Caffeine bounds its write buffer and makes a writer do the maintenance when the buffer is full. We do the same:

- Each stripe keeps an approximate count, `pending`: a writer increments it after its push (plain, racy), and the transfer resets it. Lost updates only delay the trigger.
- When a write leaves its stripe above `INTAKE_BACKLOG` (16 384), the writer runs a drain itself, which empties every stripe. If another thread is draining, it yields until that drain ends.
- This happens in `afterWrite`, outside the bin lock. The wait is capped at 1 ms, so a drainer that needs a lock the writer holds (a listener writing under an outer bin lock) cannot deadlock with it. A drainer's own nested writes never wait.
- Normal workloads never reach the limit: a drain runs at least once per tick (268 ms), and 16 K pushes per stripe in that time means more than 60 K timed writes per second on a single stripe. Under the stress test the writers are throttled to what the drainer can file (about 10 M put+remove/s on 8 hardware threads), and the intake stays at about 115 K nodes.

**Test:** `removeChurnWithLongTtlKeepsTheIndexBounded` (module `ochm-tests-stress`) samples the index and the intake every 500 ms during full-speed put+remove churn with a 1 h TTL. Without the credit, the index reaches 2 M within 0.5 s (bound 113 K). Without back-pressure, the intake reaches 6.7 M within 1 s (bound 4 M).

---

## 6. API

### 6.1 Construction and writes

```java
new ConcurrentHashMap<>(initialCapacity, /*defaultTtl*/ Duration.ofMinutes(5));
// or a small builder: .defaultTtl(..).ticker(..).wheelSlots(..).drainBudget(..)

V put(K k, V v);                         // TTL = map default (0 = never)
V put(K k, V v, Duration ttl);           // per-entry TTL, or EXPIRY_NEVER; ZERO/negative = already expired (see below)
V putIfAbsent(K k, V v, Duration ttl);
boolean replace(K k, V old, V v, Duration ttl);
Duration getTtl(K k) / boolean setTtl(K k, Duration ttl);   // optional: adjust without rewriting the value
```

**TTL arguments**
- **Positive `Duration`**: the TTL.
- **`EXPIRY_NEVER`**: no expiry. Use a named constant, `ChronoUnit.FOREVER.getDuration()`, compared with `equals`.
- **Map default**: use the overloads without a TTL argument.
- **`Duration.ZERO` or negative: already expired.** This follows Valkey `SET … PX` / `EXPIRE` with a past time (`checkAlreadyExpired`):
  - nothing is inserted;
  - an existing live entry is removed with **DELETED(EXPIRED)**;
  - the method returns the old value, as `put` would.
- This replaces the earlier Coherence-style `long` sentinels (0 = default, -1 = never). With `Duration`, those would be ambiguous against "already expired". **D2: no `long`-millis overload is offered.**

### 6.2 Semantics of TTL on update (choose explicitly)

| Policy | Behaviour | Precedent |
|---|---|---|
| **Reset to default on every write** (recommended default) | `put(k, v)` sets `now + defaultTtl` | Coherence `LocalCache` (`setValue` reschedules), Caffeine `expireAfterWrite` |
| Keep the existing deadline on update | `put(k, v)` keeps the old deadline | Valkey `SET … KEEPTTL`; a plain `SET` *clears* the TTL (`setKey` → `removeExpire` unless `SETKEY_KEEPTTL`, `db.c`) |
| Per-entry policy function | `ExpiryPolicy { ttlOnCreate(k,v); ttlOnUpdate(k,v,oldTtl) }` | JCache / Ignite, Caffeine `Expiry` |

Recommended: the default policy plus the optional `ExpiryPolicy` hook, which `compute*`/`merge` need anyway because they have no TTL parameter.

### 6.3 Types to program against (added 2026-11-29)

The public API is a chain of interfaces, so callers need not name the implementation class:

| Type | Adds | Implemented by |
|---|---|---|
| `java.util.concurrent.ConcurrentMap` | the map itself | everything below |
| `ObservableMap` | listener registration, `ClearEvents` (§7) | `ObservableConcurrentHashMap` |
| `ExpiringMap` | the TTL operations, `EXPIRY_NEVER`/`KEEP_TTL`, `expireNow`, `nextExpiryDelay`, `expiryStats`, `mappingCount` (§6.1) | `ObservableConcurrentHashMap` |
| `Cache` | name, factory, configuration, `stats()` (§11) | factory-owned caches (`CacheImpl`, package-private) |

`ExpiringMap` extends `ObservableMap`, because every expiry is reported as an event. The concrete class is needed only for its constructors and for the JDK-specific bulk operations (`forEach`/`search`/`reduce` with a parallelism threshold, `keySet(V)`), which no interface declares. The constants also stay reachable as `ObservableConcurrentHashMap.EXPIRY_NEVER`, since a class inherits its interfaces' constants.

---

## 7. Events

### 7.1 Event model (Coherence-compatible shape)

```java
interface MapListener<K,V> {
    default void entryInserted(MapEvent<K,V> e) {}
    default void entryUpdated (MapEvent<K,V> e) {}
    default void entryDeleted (MapEvent<K,V> e) {}   // explicit removal and expiry
    default void entriesCleared(ObservableMap<K,V> source) {}  // clear() with ClearEvents.CLEARED (D6)
    default void rejectItem   (MapEvent<K,V> e) {}   // mode D queue full: e was NOT delivered (D8)
}
final class MapEvent<K,V> {
    int id;                     // INSERTED | UPDATED | DELETED
    K key; V oldValue, newValue;
    Cause cause;                // EXPLICIT | EXPIRED   (later: EVICTED, REPLACED, …)
    boolean isSynthetic()  { return cause != Cause.EXPLICIT; }   // Coherence naming
    boolean isExpired()    { return cause == Cause.EXPIRED; }
}
```

Registration scopes, as in Coherence `ObservableMap`: all entries, per key (`addMapListener(l, key, lite)`), and optionally per filter (`Predicate<MapEvent>`), which can come later. **Lite** registrations receive events without `oldValue`/`newValue`.

### 7.2 Which operations emit what

| Operation | Events |
|---|---|
| `put` / `put(…, ttl)` | INSERTED (absent) or UPDATED (present). If the present entry had expired: DELETED(EXPIRED), then INSERTED. |
| `putIfAbsent` | INSERTED only when it inserted. An expired existing entry counts as absent (DELETED(EXPIRED), then INSERTED). |
| `replace(k,v)` / `replace(k,o,n)` / `replaceAll` | UPDATED per replaced entry. |
| `computeIfAbsent` / `compute` / `computeIfPresent` / `merge` | INSERTED / UPDATED / DELETED(EXPLICIT), depending on the outcome. Nothing if the function returns the same "absent" state. |
| `remove(k)` / `remove(k,v)`, `keySet().remove`, `iterator.remove()`, `values().remove`, `entrySet().removeIf`, … (all via `replaceNode`) | DELETED(EXPLICIT). |
| `clear()` | Per `ClearEvents` setting (D6): `NONE` (default) emits nothing; `PER_ENTRY` emits DELETED(EXPLICIT) per entry, collected per bin under its lock; `CLEARED` emits one `entriesCleared` callback. |
| `putAll` | Per entry, as `put`. |
| `put`/`putIfAbsent`/`setTtl` with an already-past TTL (§6.1) | Nothing inserted. If a live entry existed: DELETED(EXPIRED). This matches Valkey, which emits `expired`, not `del`, in this case. |
| Expiry (drain, write-path discovery, `expireNow`) | DELETED(EXPIRED), exactly once per entry. |
| Reads | None (R6). |

### 7.3 When listeners run relative to the bin lock (the key trade-off)

| Mode | How | Ordering | Risk |
|---|---|---|---|
| **A. Synchronous, inside the bin lock** | Call listeners before releasing `synchronized (f)` | Strict per-key order | A slow listener stalls that bin. A listener that writes to *another* bin can deadlock with a listener doing the reverse. A listener that writes to the same bin re-enters the bin lock (`synchronized` is reentrant), which can corrupt the bin mid-operation. Coherence allows this mode but forbids cache calls inside it. Caffeine's `evictionListener` runs this way, inside `computeIfPresent` (`BoundedLocalCache.evictEntry` → `notifyEviction`). |
| **B. Synchronous, after the bin lock is released** (recommended default) | Collect events into a small per-operation holder, release the lock, then call listeners on the same thread | Per-thread program order. **Cross-thread same-key order is not guaranteed**: thread A's EXPIRED can be delivered after thread B's INSERTED for the same key. | Listeners may write to the map freely; no deadlock. |
| **C. Asynchronous with per-key ordering, via a user-supplied `Executor`** | Events go to one of K serial queues chosen by `spread(key.hashCode()) & (K-1)`; the map creates no threads (R5), and the executor runs each queue's drainer task. Same scheme as Hazelcast's `StripedExecutor` (order key = `key.hashCode()`). | Per-key order preserved | Delivery is decoupled. Each queue is **bounded**. Overflow policy as in mode D (D8): reject the incoming event, call `rejectItem`, count it in `rejectedEvents`. |

**Flattening in mode B.**
- Each thread keeps a small delivery queue, held in a `ThreadLocal` or carried in the per-operation holder.
- If a listener writes to the map while events are being delivered, the events of those nested writes are **appended**, then delivered after the current listener returns. They are never delivered recursively.
- This bounds stack depth and keeps one thread's events in program order.
- It is Valkey's model: synchronous notifications must not write; writes go into `VM_AddPostNotificationJob`, which runs after the notification; nested notifications are opt-in. Valkey also leaves infinite listener-write loops to the user, and so do we.

To get per-key order in mode B without locks, put a **per-node version**, or stamp the event with a per-bin sequence taken under the lock, so listeners can discard stale or out-of-order events. Coherence's `VersionAwareMapListener` uses the same idea.

Recommendation: **B by default; A as an opt-in `SynchronousListener` marker for fast, map-free listeners; D (§7.5) for slow listeners.** Mode C remains for users who want their own `Executor` instead of the factory's threads.

### 7.5 Mode D: delivery on factory-owned event threads (allowed by the amended R5)

Delivering on a different thread is **not automatically faster**.

| Listener cost | Faster mode | Why |
|---|---|---|
| Cheap (a counter, a small in-memory update) | **B** (same thread, after the lock) | A hand-off costs more than the listener: allocate an event, put it in a queue, and on the consumer side take cache misses on the event, key and value and sometimes wake a parked thread. A direct call costs a few ns and stays cache-hot. |
| Slow (I/O, logging, network, a large computation) | **D** | The writer pays only the enqueue. Listener time leaves the write path entirely, and leaves the cleanup budget too: EXPIRED events from a drain no longer eat into the 1 ms. |

The crossover is roughly where a listener takes longer than about 1 µs. **That number is an estimate; measure it** (§9).

**Design of D:**
- **Threads:** T dispatcher threads per `CacheFactory`, **shared by all its caches**. The default is small, e.g. `min(4, NCPU/2)`. Sharing follows Hazelcast's event threads and Ignite's one TTL worker for all caches: many caches must not mean many threads.
- **Routing:** an event goes to dispatcher `hash(cacheId, spread(key.hashCode())) % T`. This keeps **per-cache, per-key order**, as Hazelcast's `StripedExecutor` does with the key hash as order key.
- **Queue:**
  - one bounded MPSC queue per dispatcher;
  - the writer does one CAS to enqueue;
  - the dispatcher drains in **batches**, which amortizes wake-ups and feeds the optional `entriesExpired(List)` callback.
- **Wake-ups:**
  - the dispatcher spins briefly, then parks, and sets a `parked` flag before it parks;
  - a writer calls `unpark` only if that flag is set, so there is no system call per event.
- **When the queue is full (D8):** the incoming event is **rejected**, never queued, and the writer never blocks.
  - The writer thread increments `rejectedEvents`, then calls the listener's `rejectItem(event)` with the rejected event.
  - `rejectItem` runs synchronously on the writer, outside the bin lock (like mode B), so it must be cheap; it is how the listener learns it has a gap for that key.
  - Per-key order of the *delivered* events is unaffected; the rejected event is simply missing from the stream.
  - `BLOCK` and `CALLER_RUNS` are **not offered**: blocking couples writers to listener speed, and caller-runs would break per-key order.
- **One path per listener.** All events for a given listener go through the same mode. If INSERTED were delivered synchronously and EXPIRED asynchronously, the same key's events could arrive out of order.
- **Selection:** per registration, `addMapListener(l, key, Delivery.ASYNC)`, or per cache in `CacheConfig`.

### 7.4 Hot-path cost

- **No listeners:** one volatile read (`listeners == null`) per write; no allocation; old values not retained beyond what CHM already returns. Hazelcast does the same: it publishes only `if (eventService.hasEventRegistration(...))`.
- **Bulk expiry events (optional):** Valkey batches `hexpired` notifications per key during field reclamation to cut event volume. An optional `entriesExpired(List<MapEvent>)` default method could receive one batch per drain, falling back to per-event calls.
- **With listeners:** one `MapEvent` per change; listener lookup is a key hash lookup only when per-key listeners exist (`MapListenerSupport`'s optimization plan: `NO_LISTENERS`, `ALL_LISTENER`, `KEY_LISTENER`).
- Listener exceptions are caught and logged (Coherence `fStrict=false`); they never break the map operation.

---

## 8. Change list by CHM area

| Area (current file) | Change |
|---|---|
| `Node`, `TreeNode` constructors | Add `deadline` and `nextExpiry`. Every copy site carries `deadline` over. |
| `putVal` | Compute the deadline; expired-existing handling (§5.1); file into the wheel; collect INSERTED/UPDATED; `maybeDrain`. |
| `replaceNode` (remove/replace) | Expired → treat as absent (+EXPIRED); collect DELETED(EXPLICIT) / UPDATED. |
| `computeIfAbsent`, `computeIfPresent`, `compute`, `merge` | Expired → absent semantics; deadline via `ExpiryPolicy`/default; events. Watch the `ReservationNode` path in `computeIfAbsent`/`compute`. |
| `get`, `containsKey`, `getOrDefault`, `Node.find`, `TreeBin.find`, `ForwardingNode.find` | Expired check, done only if `deadline != 0` (no clock read otherwise). |
| `Traverser` / `BaseIterator` / spliterators / bulk tasks (`ForEach*`, `Search*`, `Reduce*`, `MapReduce*`) | Skip expired nodes. Many bulk task classes share `Traverser.advance()`; filtering there covers most of them. |
| `transfer`, `treeifyBin`, `untreeify`, `TreeBin` constructor | Preserve `deadline`. Optional phase 2: drop expired nodes during transfer (free cleanup; needs `addCount` and events). |
| `size`, `mappingCount`, `isEmpty` | `maybeDrain` first (gated). |
| `clear` | DELETED events per bin. |
| `writeObject` / `readObject` | Write the **remaining TTL** (ticks are meaningless across JVMs); skip expired entries. |
| `KeySetView`/`ValuesView`/`EntrySetView`, `MapEntry.setValue` | Go through the methods above, so events and expiry follow automatically. Verify no direct node mutation remains. |
| `addCount` | Unchanged; expiry removal calls `addCount(-1, …)`. |
| New classes | `ExpiryWheel` (intake stripes, owned slots, transfer and drain, `nextExpiryDelay`), `ExpiryScheduler` with its pacer (§5.4), `Ticker`, `ExpiryPolicy`, `MapListener`, `MapEvent`, `ListenerSupport` (all / key / filter, lite / standard, sync marker), `ExpiryStats` (§5.6). |
| Every write entry point | Read the ticker once and pass `nowTick` down (§3.2). Handle an already-past TTL (§6.1). |

---

## 9. Verification plan

- **Regression:** port the JSR-166 TCK `ConcurrentHashMap` tests (`ConcurrentHashMapTest`, `ConcurrentHashMap8Test`) and run them with TTLs disabled and with a long default TTL. Behaviour must be identical.
- **Deterministic expiry tests:** a manual `Ticker`. Cover visibility at tick boundaries (round-up rule), every operation in §7.2, an update that extends vs one that shortens the TTL, and resize/treeify during pending expiries (§4.4).
- **Concurrency (jcstress):**
  - drain vs `put` of the same key: exactly one EXPIRED, and the INSERTED value is never lost;
  - drain vs `transfer`: no orphaned or never-expiring entries;
  - concurrent filing: a node is filed at most once;
  - drainer "clear, then re-check" vs a writer setting a deadline (§4.1): a node with `deadline != 0` is never left unindexed;
  - drainer handoff: two successive drainers on different threads see each other's slot writes (release/acquire on `drainStatus`).
- **Benchmarks** (existing suite, `--pollute`):
  1. **TTLs disabled vs the current map**: must be within noise, which proves near-zero cost for unused features.
  2. **`get` on TTL entries**: real clock vs the timekeeper's cached tick (§12.1). Formerly: if significant, consider the opt-in cached clock below.
  3. **`putRemoveConcurrent` with a TTL**: intake contention. The probe striping should keep it flat.
  4. **Drain latency**: the p99 of the unlucky caller, using JMH `SampleTime` mode, for both the batch and smooth presets (§5.3).
  5. **`getMiss` with a TTL map**: the cost of the `drainStatus == REQUIRED` opaque read (§5.2).

**Known remaining cost:** every read of a TTL entry reads the clock (`System.nanoTime()` ≈ 15–25 ns via vDSO on Linux, comparable to a whole `get`). Without a thread (R5) there is no cheap bounded-staleness clock. If benchmark 2 shows this matters, the escape hatch is an **opt-in** coarse clock updated by a user-supplied scheduler, keeping R5 by default.

---

## 10. Phasing

1. **Expiry core:** fields, ticks, `Ticker`, factory timekeeper (cached tick + per-tick cleanup, §12.1), default and per-entry TTL, already-past-TTL semantics, logical expiry on all read paths, write-path removal, the intake plus owned wheel with the gated dual-budget drain and `drainStatus`, `expireNow()`, `nextExpiryDelay()` with the optional `ExpiryScheduler`, metrics, serialization. Tests and benchmarks 1–5. If the wheel slips, ship the scan drain (§4.0 option S) first; it needs no `nextExpiry` field.
2. **Events and factory:** `MapListener`/`MapEvent`/`ListenerSupport`, delivery mode B with the flattening queue, per-key registration, lite mode, `SynchronousListener` (mode A), `CacheFactory`/`CacheConfig` (§11), mode D dispatcher (§7.5).
3. **Refinements:** filter registration, `ExpiryPolicy`, expired-node dropping in `transfer`, copy-filing in `transfer`, optional `TimedNode`, hierarchical wheel if long TTLs dominate drain cost, async mode C.

---

### 10.1 Phase 1 status (branch `expiry-events`)

**Implemented** in `ConcurrentHashMap.java`, now `ObservableConcurrentHashMap.java` (section "Expiry support"), plus `Ticker` and `ExpiryStats`:
- `Node.deadline` (int ticks, 0 = never) and `Node.nextExpiry`; deadlines carried through `transfer`, `treeifyBin`, `untreeify`, `putTreeVal` and `readObject`.
- Constructors `(initialCapacity, defaultTtl[, ticker])`; `put/putIfAbsent/replace(…, Duration)`, `getTtl`, `setTtl`, `defaultTtl()`, `EXPIRY_NEVER`, `KEEP_TTL` (D1, D2).
- Already-past TTL: nothing inserted, a live entry removed and counted as expired (§6.1).
- Reads hide (`get`, `containsKey`, `getOrDefault`, every traverser, iterator, spliterator and bulk task via a per-traversal tick snapshot); writes under the bin lock treat expired entries as absent in `putVal`, `replaceNode`, `computeIfAbsent`, `computeIfPresent`, `compute`, `merge` (an expired node is **reused** for an insert, so the size is unchanged).
- Padded intake stacks + drainer-owned single-level wheel (4096 slots), re-file on drain, validate by key, "clear, then re-check", gated drain from writes / expired read hits / `size()`, dual budget (1024 nodes, 1 ms), `expireNow()`, `expireNow(budget)`, `nextExpiryDelay()`, `expiryStats()`.
- Serialization writes the remaining TTL per entry and the default TTL as a stream field; expired entries are skipped.

**Deviations from the text above (deliberate):**
- **Intake transfers are not counted against the node budget.** Counting them let a high insert rate starve slot processing. A transfer is O(1) per node with no locks.
- **The `get`-miss rule (drain if `REQUIRED`) is not implemented.** It would add an opaque read to every miss; writes and expired hits already resume an interrupted drain.
- **The timekeeper (§12.1) and `ExpiryScheduler`/pacer (§5.4) move to phase 2**, with `CacheFactory`: the timekeeper is a per-factory thread and the scheduler is mostly superseded by it. Phase 1 reads `System.nanoTime()` on reads of TTL entries.
- **Serial form changed**: streams from `java.util.concurrent.ConcurrentHashMap` (or from this class before phase 1) cannot be read.
- **`clear()`** leaves stale wheel references; the drain discards them (events per D6 come in phase 2).

**Cost with TTLs unused (benchmark 1), investigated with `-XX:+PrintInlining` and `-prof gc`:**
- First version: `containsKey` −5.0 %, `putRemove` −8.5 % vs the JDK map (3 forks, size 1000, `--pollute`). Causes found: `beginWrite` (126 B) and `afterWrite` (48 B) were not inlined, so every untimed write made out-of-line calls; `putVal`/`replaceNode` grew from 432/437 to 692/677 bytecodes; `get` did an extra *volatile* load of `deadline`.
- Fixes: (1) `deadline` is a plain field; readers load `val` (acquire) then `deadline`, writers store a changed deadline with a volatile store *before* `val`, and the drainer's re-check uses a volatile load (keeps the §4.1 Dekker argument). (2) Tiny, always-inlined guards in front of `beginTimedWrite`/`afterTimedWrite`. (3) **Untimed fast paths:** while the default TTL is "never" and no index exists, `putVal` and `replaceNode` run the unmodified JDK code; if they meet a node with a deadline (only in a race with a first TTL write) they back out before changing anything and redo the operation on the timed path (`untimedFastPathHandsOverWhenTheFirstTtlWriteRaces`).
- After the fixes: `putRemove` −4.8 %, `containsKey` −5.3 %, `getHit` −1.1 % (noise); `getHit` and `containsKey` run the same code yet swing ±5 % between builds, which points at code alignment. `putRemove` allocates **40 B/op vs 32 B/op** (one node per operation): the remaining write gap is the +8 B per node of D3. The optional `TimedNode` (§3.1) is the way to remove it. **Accepted 2026-11-26:** the remaining ~5 % on single-threaded micro-benchmarks is accepted; `TimedNode` stays deferred.

**Tests:** `ExpiryTest` (26, manual ticker: rounding, D1/KEEP_TTL, never, already-past TTL, every write path on expired entries, views/bulk ops, budgets, re-file, multi-revolution TTLs, resize and tree bins, serialization, a drain triggered inside a compute, the untimed→timed hand-over race, a concurrent stress test) and `DifferentialTest` (300 K random operations vs the JDK map: no TTL, long default TTL, mixed never entries).

### 10.2 Phase 2, step 1 status: events in the map

**Implemented:** `MapListener` (`entryInserted`, `entryUpdated`, `entryDeleted`, `entriesCleared`, `rejectItem`), `MapEvent` (`ENTRY_INSERTED/UPDATED/DELETED`, `Cause.EXPLICIT/EXPIRED`, `isSynthetic`, `isExpired`), `Delivery` (`SYNC_AFTER_LOCK` = mode B, default; `SYNC_UNDER_LOCK` = mode A; `ASYNC` = mode D, step 3), `ClearEvents` (D6), and on the map `addMapListener`, `addKeyListener`, `removeMapListener`, `removeKeyListener`, `setClearEvents`. Registrations are a copy-on-write `ListenerSupport` snapshot; lite registrations get value-less events.

**How it works**
- Every write records at most two events in its `WriteOp`, under the bin lock: DELETED(EXPIRED) for an expired entry it removed or reused, then its own INSERTED / UPDATED / DELETED. Drains report DELETED(EXPIRED) from `expireKey`; already-past TTLs report DELETED(EXPIRED) (§7.2).
- **Under-lock hook (modes A and D):** fired as the last step inside the lock, or **before** any change of the bin's head node, whichever comes first. The bin lock *is* the head node: once a new head is published, another thread can lock it and report on the same key. Inserting into an empty bin locks the new node before the CAS publishes it; reservation paths fire before the node becomes visible. This is what gives mode A (and later D) strict per-key order.
- **Mode B:** delivered after the lock, on the writing thread; events caused by listener writes are queued per thread and delivered after the listener returns (flattening, §7.3).
- **No listeners:** the untimed JDK fast paths stay; their gates check one more field.
- A listener that calls `expireNow()` / `nextExpiryDelay()` while the same thread is draining gets 0 instead of waiting for itself.

**Tests:** `EventTest` (17). The key one replays mode-A events from 4+ threads (puts, TTL puts, removes, the compute family, merge, replace, drains) into a model and checks every transition and the final state; with the head-change fix reverted it fails 4 runs out of 5.

### 10.3 Phase 2, step 2 status: `CacheFactory` and the timekeeper

**Implemented:** `CacheFactory` (`getDefault`, `create`, `getCache(name)`, `getCache(name, cfg)` with conflict check, `defineScheme`, `configFor`, `cacheNames`, `destroyCache`, `close`, `runTimekeeper`), `Cache` (interface), `CacheConfig` and `FactoryConfig` (programmatic builders, D12), `CacheStats` (D13), and `MapListener.cacheDestroyed`.

**Choices made while implementing**
- A cache **is** the map: `CacheImpl extends ConcurrentHashMap implements Cache`, so a cache adds no wrapper call. Caches are not serializable (they belong to a factory).
- **Schemes:** `*` matches any run of characters; the pattern with the most literal characters wins, ties go to the earliest definition; other regex characters are literal.
- **Timekeeper modes:** `THREAD` (default: one daemon thread `<name>-timekeeper`, started on the first TTL write in any cache of the factory), `MANUAL` (no thread; `runTimekeeper()` does one pass, for tests), `OFF` (caches behave like standalone maps).
- **Cached tick:** published every 2²⁵ ns ≈ 34 ms (D9). Reads of TTL entries and traversal snapshots use it; writes, compute and drains keep the real clock, so a stalled timekeeper can only make expiry late (§12.1). All caches of a factory share the factory's time origin.
- **Cleanup:** at every tick boundary, or while some cache has work left, each cache with an index gets one budgeted drain per pass (round robin); the thread loops without parking while work is left.
- **Caller fallback (D9 on):** a caller drains only when the cache is at least 2 ticks behind; `callerFallback(false)` disables caller drains entirely.
- **Not done:** the optional per-cache `keyType`/`valueType` checks, and `ExpiryScheduler`/pacer for standalone maps (§5.4); the timekeeper covers factory caches.

**Tests:** `FactoryTest` (18): registry, conflicts, schemes, destroy and close (thread stops), one thread for 50 caches, default factory, default delivery, cached tick vs real clock, no caller drains while the timekeeper keeps up, fallback when it falls behind, no-fallback mode, backlog loops, OFF mode, shared tick scale, timely expiry in an idle cache from the real thread (never early, about one tick late at most), and a 2-second race of 4 writers with the real timekeeper checked against a mode-A replay model.

### 10.4 Phase 2, step 3 status: mode D (factory dispatcher threads)

**Implemented:** `Delivery.ASYNC` on factory caches (per registration, or per cache through `CacheConfig.defaultDelivery`), `EventDispatcher` (package-private), `FactoryConfig.eventThreads` (default `min(4, max(1, NCPU/2))`) and `eventQueueCapacity` (default 8192 per thread, rounded up to a power of two), `CacheFactory.flushEvents(Duration)`, `CacheStats.rejectedEvents`, and D8 rejection through `MapListener.rejectItem`. Standalone maps still reject `ASYNC` with `IllegalStateException`.

**How it works**
- **Threads:** `<factory>-events-<i>`, daemon, created on the first `ASYNC` registration in any cache of the factory (no threads before that), shared by all its caches, stopped by `close()` after the queued events are delivered.
- **Routing:** lane = `((key.hashCode() ^ cacheSeed) * golden-ratio)`, reduced to `[0, T)` by multiply-shift; `cacheSeed` differs per cache, so caches spread their keys differently.
- **Queue:** one bounded MPSC array queue per thread (JCTools-style): producers claim a slot with one CAS on a padded producer index and store with release; the consumer reads slots in index order and waits briefly for a claimed slot that is not yet stored.
- **Per-key order:** the enqueue is part of the under-lock hook of step 1 (`fireLocked`), so it happens under the bin lock and before any head change. A key's events therefore enter its lane in lock order and one thread delivers them in that order. A write's two events (DELETED(EXPIRED), then its own) travel as **one item**: both are queued or both are rejected.
- **No system call under the lock:** the writer enqueues under the lock and calls `wake(lane)` in `fireAfter`, after the lock. `wake` unparks only if the lane's `parked` flag is set (Dekker: the consumer sets `parked`, then re-checks the queue; the producer CASes the index, then reads `parked`). A 100 ms park timeout is a backstop only.
- **Full lane (D8):** the item is not queued. After the lock the writer adds the number of rejected events to `rejectedEvents`, then calls `rejectItem(event)` once per rejected event on every mode-D registration that would have received it (lite registrations get lite events). The writer never blocks.
- **Control callbacks:** `entriesCleared` is called on the clearing thread and is not ordered with events still queued. `destroyCache` waits up to 5 s for queued events before calling `cacheDestroyed`, so it is the last callback; `close` waits once (up to 5 s) for all caches together, then destroys them. Events queued before `removeMapListener` may still arrive after it returns.
- **`destroyCacheNow(name)`:** kills the cache immediately: it marks the map so dispatchers **discard** its queued events, clears it without events, and calls `cacheDestroyed` at once on the calling thread, without waiting. A listener call already running on a dispatcher is not interrupted and may finish after the call returns.
- **`flushEvents(timeout)`:** waits until everything enqueued before the call is delivered (per-lane delivered index); returns at once on a dispatcher thread.
- **Cost:** no change for maps without listeners (the gates are untouched); with listeners, two field checks per write when no `ASYNC` registration exists.

**Tests:** `AsyncEventTest` (15): queue order under 4 producers with wrap-around and full queue; capacity rounding; write order on one thread per key; writers not waiting for a slow listener; full-queue rejection (including an expired-entry write whose two events are rejected together) reported on the writer thread and counted; lite and per-key registrations; config default `ASYNC`; expiry events via the dispatcher; A, B and D on one cache see the same per-key sequences; listener writes from the dispatcher; destroy delivers queued events before `cacheDestroyed`; `destroyCacheNow` returns at once and drops queued events; one thread set for 20 caches, stopped by `close`; no threads before the first `ASYNC` registration; a 2-second race of 4 writers with the real timekeeper replayed through a mode-D listener (every transition valid, each key on one thread, final model empty). **Mutation check:** moving the enqueue after the lock makes the race test fail 3 runs out of 3.

**Not done:** the optional `entriesExpired(List)` batch callback; mode C (user `Executor`, phase 3); measuring the B/D crossover (§7.5 estimates ~1 µs per listener call).

### 10.5 Refactoring after phase 2 (2026-11-26)

- **`ObservableMap<K,V>`** (public interface, extends `ConcurrentMap`): the listener registration methods and `set/getClearEvents`. `ObservableConcurrentHashMap` implements it and `Cache` extends it. `MapEvent.getSource()`, `MapListener.entriesCleared` and `MapListener.cacheDestroyed` now use `ObservableMap`, so listeners do not depend on the implementation class (§7.1).
- **`close()`** flushes the dispatchers once for all caches instead of once per cache (before: up to 5 s per cache with a stuck listener).
- Internal: one `claimAndDrain` helper behind `maybeDrain` and `timekeeperDrain`; `EventDispatcher.deliver(op)` replaces an empty-statement branch; `ListenerSupport` computes its mode flags with one helper.
- Tests: shared `ManualTicker` and `Recorder` replace four and two copies; new `listenersSeeTheCacheThroughObservableMap`.
- Deliberately not changed: the duplicated untimed/timed `putVal`/`replaceNode` (inlining), the per-method expiry logic in the compute family (mirrors the JDK structure), `WriteOp` as the mode-D queue item (saves an allocation), plain factory fields in the map (hot-path reads).

### 10.6 Comparison with Caffeine 3.3.1 and Coherence CE 26.1 (quick pass, 2026-11-26)

**Setup:** JDK 25.0.5, 4 CPUs, 2 GB heap. JMH with 1 fork, 3×1 s warm-up and 3×1 s measurement, so 4-thread rows have wide error bars. Implementations:
- `ocm`: our standalone map.
- `ocmCache`: a factory cache (timekeeper, cached tick).
- `caffeine`: default executor.
- `coherence`: `LocalCache`, unlimited units.
- `jdk`: baseline.

Commands: `./bench.sh --caches --quick`, `./bench.sh --churn [--rate N]`, `./bench.sh --footprint`. Raw files: `target/jmh-results/caches-*`, `churn-*`, `footprint-*`. Code: `src/test/java/switchx/research/bench/Cache*`.

**TTL read/write cost** (ops/µs, 10 000 entries, TTLs of 1–2 h so nothing expires). *Higher is better.*

| benchmark | TTL | jdk | ocm | ocmCache | caffeine | coherence |
|---|---|---|---|---|---|---|
| getHit 1t | none | 114 | 107 | 108 | 96 | 13.5 |
| getHit 1t | default | – | 22.8 | **101** | 20.2 | 11.0 |
| getHit 1t | per-entry | – | 23.1 | **101** | 12.3 | 11.0 |
| getHit 4t | default | – | 83 | **390** | 83 | 32 |
| putUpdate 1t | default | – | 17.3 | 17.3 | 15.3 | 5.7 |
| putUpdate 1t | per-entry | – | **17.8** | 17.6 | 7.6 | 2.4 |
| putUpdate 4t | per-entry | – | **52** | 50 | 30 | 1.2 |
| putRemove 1t | none | 22.5 | 24.0 | 23.7 | 14.0 | 5.5 |
| mixed 90/10 4t | per-entry | – | 95 | **207** | 44 | 14.5 |

- **Reads of TTL entries:** a standalone map reads `System.nanoTime()` on each one, as Caffeine does, and lands at the same speed. A factory cache reads the timekeeper's cached tick and stays within ~6 % of no-TTL reads: about **4.4× Caffeine**.
- **Writes:** with a default TTL we're on par with Caffeine. With per-entry TTLs we're **2.3× Caffeine at 1 thread and 1.7× at 4 threads**.
- **Coherence `LocalCache`:** slow even without TTLs. Its reads update access statistics, and every write takes one cache-wide monitor, so at 4 threads it reaches only 2–8 % of our write speed.

**Listener cost** (ops/µs, no TTL, one listener that increments a `LongAdder`). *Higher is better.*

| benchmark | none (ocm / caffeine / coherence) | sync (ocm B / caffeine same-thread) | under lock (ocm A / coherence) | async (ocm D / caffeine commonPool) |
|---|---|---|---|---|
| putRemove 1t | 22.9 / 14.0 / 5.6 | 7.8 / 12.6 | 12.2 / 3.9 | 2.0 / 3.7 |
| putRemove 4t | 57 / 36 / 3.4 | 17.1 / 30.5 | 29.4 / 2.7 | 6.9 / 13.3 |
| putUpdate 4t | 71 / 57 / 6.8 | 33 / 52 | 45 / 5.2 | 13.9 / 21.0 |

- **Event counts per operation differ.** Caffeine reports removals and replacements only, never inserts: `putRemove` gives it 1 event per operation where we and Coherence get 2. It also skips a replacement when the new value is the same object, so `putUpdate` writes a fresh value each time.
- **Our mode B is slower than our mode A**, and Caffeine's same-thread listener is 1.6–1.8× faster than mode B. That holds on `putUpdate` too, where everyone gets one event. The likely cause is B's per-write `ThreadLocal` handling plus an `ArrayDeque` allocation for flattening. **This is the main improvement target for events.**
- **Async:** Caffeine's async path is about 1.5–1.9× ours.
  - Ours keeps per-key order and has bounded queues. At 4 threads it rejected about 7 % of events with a 65 536-slot queue per thread (D8), reported each through `rejectItem`, and the writers never blocked.
  - Caffeine's async path has no ordering guarantee and an unbounded queue (`ForkJoinPool.commonPool`).
- **Coherence's listeners** run while holding the cache monitor.

**Expiry churn** (4 writers insert fresh keys; TTL 1 s, or 1–2 s per entry; live entries vs ideal = rate × mean TTL; per-entry ratios corrected for the 1.49 s mean TTL). *max/ideal: lower is better (1.0 = expired entries removed instantly). Write rate: higher is better.*

| rate | variant | ocm | ocmCache | caffeine | coherence |
|---|---|---|---|---|---|
| 1 M/s | default: max/ideal | 1.28 | 1.31 | **1.07** | 1.33 |
| 1 M/s | per-entry: max/ideal | 1.19 | 1.21 | 2.18 | 1.20 |
| 3 M/s | default: max/ideal | 1.37 | 1.32 | 1.32 | 1.71 (reached only 2.1 M/s) |
| 3 M/s | per-entry: max/ideal | **1.19** | 1.21 | 2.26 | 1.41 (reached only 1.9 M/s) |
| unthrottled | default: write rate (M/s) | **7.6** | **7.9** | 3.6 | 2.4 |
| unthrottled | default: max/ideal | 3.6, growing | 3.4, growing | 1.65 | 1.63 |

- **At realistic rates,** our expired-entry backlog is bounded and close to tick granularity: about the same as Coherence, better than Caffeine's per-entry `TimerWheel`, and worse than Caffeine's expire-after-write deque.
- **Only `ocmCache` cleans up when idle,** thanks to the timekeeper. The others keep their expired entries until the next call (Caffeine was configured without a `Scheduler`).
- **Weakness found:** with writers inserting unthrottled, ours writes 2–3× faster than the others, but **expiry cannot keep up**.
  - One drainer handles at most 1 024 entries per drain, and nothing slows writers down, so the backlog grows until the heap is full. A 15 s run at 2 GB fell to 0.37 M/s in GC.
  - Caffeine avoids this with backpressure: a writer runs maintenance when its write buffer is full.
  - Candidate fixes: writers help drain once the backlog passes a threshold, a larger budget while behind, or several drainers working on different slots.

**Memory per entry** (1 M entries; keys and values not counted). *Lower is better.*

| | jdk | ocm / ocmCache | caffeine | coherence |
|---|---|---|---|---|
| no TTL | 40.4 B | 48.4 B (+8) | 40.4 B (+0) | 79.2 B (+39) |
| default TTL | – | 48.4 B (+8) | 80.4 B (+40) | 119.6 B (+79) |
| per-entry TTL | – | 48.4 B (+8) | 80.4 B (+40) | 121.7 B (+81) |

Ours costs +8 B per entry whether TTLs are used or not (D3); Caffeine pays nothing without expiry and +40 B with it.

**Next steps suggested by the results:** (1) bound the expiry backlog under unthrottled inserts, and (2) make mode B cheaper: both done in §10.7; (3) a full 3-fork run for headline numbers: not done.

### 10.7 Fixes from the comparison (2026-11-26)

**1. Shared expiry: the expiry backlog stays bounded under unthrottled inserts.**
- **Cause:** one drainer at a time ran `expireKey` for every due entry (bin lock, removal, events), at most 1 024 entries per drain, and nothing slowed writers down. Four writers inserting at full speed outran it.
- **Change:** the drainer still owns the wheel, but its walk no longer expires entries. It un-indexes each due node (`nextExpiry = null`, as before) and adds it to a batch of 64; full batches go onto a lock-free Treiber stack, `ExpiryWheel.due`.
  - The drainer then expires batches until the stack is empty or its time budget runs out.
  - **Every timed write that finds the stack non-empty pops and expires one batch** (`helpExpire`, at the start of `maybeDrain`).
  - This includes factory caches, whose callers otherwise leave cleanup to the timekeeper: helping is bounded (64 keys) and happens only when expiry work is actually waiting.
  - Expiry throughput therefore grows with the number of writers, and the extra work a writer takes on is bounded, without blocking anyone.
- **Correctness** is unchanged:
  - `expireKey` validates by key under the bin lock, so it is safe on any thread.
  - A node handed off and then re-filed by a concurrent write is handled as before ("clear, then re-check").
  - Reads still hide expired entries that wait in a batch.
  - `expireNow()` and drains without a time budget empty the stack; `nextExpiryDelay()` returns 0 while batches wait; a partly filled batch is always handed off, never dropped.
- **New test:** `sharedExpiryRemovesEveryKeyExactlyOnce`. Four writers insert 800 K distinct keys while another thread advances the clock; every key must get exactly one DELETED(EXPIRED), and `expiredCount` must equal the number inserted.
- **Results** (unthrottled, 4 writers, 1 s TTL):
  - Before: the backlog grew without bound; after 15 s the 2 GB heap was full and throughput fell to 0.37 M/s.
  - After: **8.8–9.4 M inserts/s sustained over 30 s**, mean live ≈ 1.5–1.6× ideal (what 268 ms ticks imply), peaks 2.3–2.4×. For comparison, Caffeine reaches 3.6 M/s and Coherence 2.4 M/s.
  - TTL write throughput without churn is unchanged (`putUpdate` 17.2 vs 17.3 ops/µs).

**2. Cheaper mode B.**
- **Cause:** `deliverAfterLock` did `ThreadLocal.set` and `ThreadLocal.remove` and allocated an `ArrayDeque` on every write.
- **Change:** one per-thread `Delivering` object (created once, never removed) holds an `active` flag. The flattening queue is allocated only the first time a listener on that thread writes to a map. Semantics unchanged (`EventTest` flattening tests).

*ops/µs, higher is better:*

| ops/µs | before | after | Caffeine same-thread |
|---|---|---|---|
| putRemove 1t | 7.8 | **13.1** | 13.2 (1 event/op vs our 2) |
| putRemove 4t | 17.1 | **32.5** | 34.4 |
| putUpdate 4t | 33 | **43.8** | 49.3 |

Mode B now matches mode A (12.3 / 30.5 / 46.0) and Caffeine's same-thread listener. Result files: `docs/bench-results/2026-11-26-after-fixes/`.

### 10.8 Complete long run (2026-11-26)

Settings: 4 CPUs, JDK 25.0.5.1. Standard suite: 2 forks with the polluted key-type profile. Cache suite: 3 forks × 5 × 1 s. Churn: 30 s measured. Files: `docs/bench-results/2026-11-26-long-run/`.

**Defect found: removed entries stayed in the expiry index.**
- What happened: `Ttl.putRemove` with a 1 h TTL ran out of heap.
- Fix: index compaction, §5.7.
- The `putRemove` rows below come from the rerun after the fix.
- The other rows are unaffected: no other benchmark removes timed entries.

**Standard suite.** Unbounded maps, no TTL, no listeners; Δ is the change vs `java.util.concurrent.ConcurrentHashMap`. Columns: jdk, ours, Caffeine (`asMap()`) and Coherence `LocalCache`. Selected rows; the full table is in `standard-table.txt`.

*Legend: ops/µs and ms⁻¹: HIGHER is better; µs/op and ms/op: LOWER is better; Δ > 0 = faster than jdk; ~ = within the 99.9 % error.*

| Benchmark | jdk | ours Δ | Caffeine Δ | Coherence Δ |
|---|---|---|---|---|
| getHit, 1 K, 1t (ops/µs) | 228 | −3.2 % | −7.2 % | −92 % |
| getHitConcurrent, 1 M, 4t | 35.2 | +0.3 % ~ | +2.1 % ~ | −66 % |
| getMiss, 1 K, 1t | 319 | +17 % | +2 % ~ | −91 % |
| putRemove, 1 K, 1t | 22.2 | −5.6 % | −44 % | −75 % |
| putRemoveConcurrent, 1 M, 4t | 17.0 | +4.3 % ~ | −31 % | −87 % |
| putOverwriteConcurrent, 1 M, 4t | 18.2 | −6.3 % | −20 % | −85 % |
| putIfAbsentHitConcurrent, 1 K, 4t | 462 | −4.7 % ~ | **+113 %** | −98 % |
| computeIfAbsentHit, 64 K, 4t | 151 | +6.8 % ~ | **+28 %** | −97 % |
| mergeSpread, 64 K, 4t | 60.9 | −8.5 % ~ | −52 % | −96 % |
| Mixed writeHeavy, 1 M, 8t | 23.7 | −14 % | −24 % | −65 % |
| Mixed readHeavy, 1 K, 8t | 497 | −4.6 % ~ | −16 % | −94 % |
| populatePresized, 10 K (ms/op) | 0.219 | −8.6 % | −52 % | −83 % |
| iterateValues, 1 M (µs/op) | 5 448 | −8.0 % | n/a | n/a |
| reduceValuesSequential, 1 K (µs/op) | 4.62 | **−28 %** | n/a | n/a |

Findings:
- **Ours is within error of the JDK map on most rows.** The costs are:
  - 3–9 % on single-thread reads and writes (the +8 B node, the `wheel == null` and `listeners == null` checks);
  - 14 % on `writeHeavy` at 1 M (7 % with `-XX:-RestrictContended`);
  - 6–15 % on full iteration of 1 M entries.
- **`reduceValuesSequential` at 1 K is 28 % slower in both passes, so it is real.** It was the per-node expiry check; fixed in §10.10 (now −8 %).
- **Caffeine's unbounded map is 2–16 % slower on reads and 20–52 % slower on writes.** It wins `putIfAbsent` and `computeIfAbsent` hits (+113 %, +28 %) because it does a lock-free `get` before locking. The JDK map, and so ours, locks the bin even when the key is present. Ours could adopt that pre-check: a phase-3 candidate.
- **Coherence `LocalCache` (synchronized writes, its own hash map) is 36–98 % slower everywhere.** Only `size()` while writing is faster.

**Cache suite.** *Legend: ops/µs, HIGHER is better; (x) = ratio to ours (`ocm`; `ocmCache` where there is no `ocm` row).*

| Benchmark | mode | ocm | ocmCache | Caffeine | Coherence |
|---|---|---|---|---|---|
| Ttl.getHit 1t | default | 22.4 | **101.8** | 20.7 (0.92) | 11.0 (0.49) |
| Ttl.getHit 1t | perEntry | 22.4 | **102.5** | 12.9 (0.57) | 10.9 (0.49) |
| Ttl.getHit_4t | default | 90.6 | **397** | 83.3 (0.92) | 31.7 (0.35) |
| Ttl.mixed90_10_4t | perEntry | 89.2 | **209** | 45.4 (0.51) | 14.8 (0.17) |
| Ttl.putUpdate 1t | perEntry | 17.4 | 17.6 | 8.4 (0.48) | 2.4 (0.14) |
| Ttl.putUpdate_4t | perEntry | 50.5 | 48.2 | 30.9 (0.61) | 1.6 (0.03) |
| Ttl.putRemove 1t (rerun) | default | 7.2 | 7.7 | 6.0 (0.83) | 4.1 (0.57) |
| Ttl.putRemove 1t (rerun) | perEntry | 5.7 | 7.4 | 5.9 (1.03) | 3.2 (0.55) |
| Listener.putRemove_4t | none | 58.4 | – | 36.0 (0.62) | 3.8 (0.07) |
| Listener.putRemove_4t | sync / underLock | 28.5 / 31.1 | – | 34.5 (1.21) | 2.5 (0.08) |
| Listener.putUpdate_4t | sync / underLock | 42.0 / 46.8 | – | 48.8 (1.16) | 5.1 (0.11) |
| Listener.putUpdate_4t | async | – | 14.1 | 19.8 (1.40) | – |
| Listener.putRemove_4t | async | – | 6.8 | 14.1 (2.09) | – |

Findings:
- **Reads of timed entries:**
  - A factory cache (cached tick from the timekeeper) reads at the speed of an untimed map: about 100 ops/µs, 4.5× Caffeine and 9× Coherence.
  - A standalone map pays `System.nanoTime()` on each read of a timed entry, about 22 ops/µs, on par with Caffeine.
- **Timed writes:**
  - Ours ≈ Caffeine with the default TTL.
  - 1.6–2× Caffeine with per-entry TTLs (Caffeine's variable expiry uses a hierarchical timer wheel that it maintains on each write).
  - 3–30× Coherence.
- **`putRemove` with TTL:**
  - The standalone map with per-entry TTLs (5.7) is now below the factory cache (7.4): without a timekeeper, the writer itself runs the compaction sweeps.
  - Both still match or beat Caffeine.
- **Async listeners (mode D) lose to Caffeine by 1.4–2.1×:**
  - Caffeine reports one event per `putRemove`; we report two.
  - Its removal listener goes to `ForkJoinPool.commonPool` as cheap tasks; ours goes through one MPSC lane per key hash plus a wake-up.
  - It is the one place where we are clearly behind; to be profiled (lane contention vs wake-up cost).
- **Sync and under-lock listeners:** about 0.85× Caffeine's same-thread listener on 4 threads (we deliver 2 events per `putRemove`, it delivers 1), and 3–12× Coherence.

**Expiry churn** (4 writers, 1 s base TTL; per-entry mean 1.49 s). *Legend: M/s HIGHER is better; max/ideal LOWER is better (1.0 = nothing kept beyond its TTL; 268 ms ticks alone allow ≈ 1.3–1.5×).*

| Rate | ocm default | ocmCache default | Caffeine default | Coherence default | ocm perEntry | ocmCache perEntry | Caffeine perEntry | Coherence perEntry |
|---|---|---|---|---|---|---|---|---|
| 1 M/s: max/ideal | 1.28 | 1.31 | 1.08 | 1.30 | 1.21 | 1.25 | 2.33 | 1.20 |
| 3 M/s: achieved M/s | 3.00 | 3.00 | 3.01 | **2.19** | 3.00 | 3.00 | 2.83 | **1.83** |
| 3 M/s: max/ideal | 1.37 | 1.32 | 1.34 | 1.67 | 1.22 | 1.22 | 2.35 | 1.47 |
| unthrottled: M/s | **9.28** | **9.55** | 4.20 | 2.18 | **8.32** | **8.50** | 2.86 | 1.84 |
| unthrottled: max/ideal | 2.17 | 2.54 | 2.20 | 1.76 | 1.69 | 2.03 | 2.35 | 1.46 |

Findings:
- **Throughput:** ours sustains 8.3–9.6 M inserts/s over 30 s, 2–3× Caffeine and 4–5× Coherence.
- **Memory under churn:**
  - With the default TTL, ours keeps expired entries a little longer than Caffeine at 1 M/s (1.3× vs 1.1×, our 268 ms tick) and as long at 3 M/s. With per-entry TTLs it keeps them for less time (1.2× vs Caffeine's 2.3×).
  - Coherence keeps the least, but it cannot reach 3 M/s.
- **When writes stop:** only factory caches clean up (the timekeeper empties them to 0); the others keep expired entries until the next access.

**Memory per entry** (1 M entries, keys and values not counted). *Legend: bytes/entry, LOWER is better.*

| | no TTL | default TTL | per-entry TTL |
|---|---|---|---|
| JDK map | 40.4 | – | – |
| ours | 48.4 | 48.4 | 48.4 |
| Caffeine | 40.4 | 80.4 | 80.4 |
| Coherence | 79.2 | 119.6 | 121.2 |

Ours adds a flat 8 B per entry; Caffeine adds 40 B and Coherence 79–81 B once expiry is used.

### 10.9 Mode D profiled against Caffeine's async listener (2026-11-26)

**What the data showed:**
- **Allocation is not the difference:** 248 B/op for ours against 224 B/op for Caffeine on `putRemove` (`-prof gc`).
- **Per delivered event, the 1-writer case was already level** with Caffeine: 3.9 M events/s against 3.6 M. The gap came from our 2 events per `putRemove` (insert + delete) against Caffeine's 1 (removals only).
- **Unpark storms.** Temporary counters in the dispatcher showed writers calling `LockSupport.unpark` 7–25× more often than lanes actually parked: 0.51 unparks per event with 1 writer.
  - `parked` stays true from the unpark until the woken thread runs, and every write in that window unparked again.
  - Each unpark is a futex wake on the writer's thread. This machine is a VMware guest, where a wake means an inter-processor interrupt (usually a VM exit), so each one is especially expensive.
  - The effect feeds itself: slow writers leave lanes idle, idle lanes park, and the next writes pay more unparks.
- **False sharing.** Every write read `parked` in `wake()`, and `parked` shared a cache line with `consumerIndex` and `deliveredIndex`, which the consumer writes per event. Every offer also read `consumerIndex` to check for space.
- **More dispatcher threads made 1 writer slower** (1 thread: 3.8, 2: 3.0, 3: 0.8 ops/µs): more idle lanes, more parking.
  - The cause is structural: lanes are fixed per key hash, to keep per-key order, so every lane wakes up.
  - In Caffeine's pool, by contrast, one awake worker can drain all the work.

**Changes (`EventDispatcher`):**
1. **One unpark per park:** `wake` unparks only if it wins a CAS of `parked` from true to false.
2. **`parked` on its own padded cache line,** and producers cache the queue bound (`producerLimit`, as in JCTools). They read `consumerIndex` only when the lane looks full.
3. **Idle strategy:** 64 spins, then 16 `Thread.yield()`, then park. On a busy machine the yields hand the CPU to writers. Parks dropped from about 180 000/s to about 500/s with 1 writer.
4. **`deliveredIndex` written with a release store** instead of a volatile store, saving a full fence per event.

**Result** (3 forks; ops/µs, HIGHER is better; events per op: ours / Caffeine):

| Benchmark | before | after | Caffeine | events per op |
|---|---|---|---|---|
| putRemove, 1 writer | 1.97 | **3.92** | 3.75 | 2 / 1 |
| putRemove, 4 writers | 6.77 | **8.02** | 11.53 | 2 / 1 |
| putUpdate, 4 writers | 14.13 | **15.43** | 15.19 | 1 / 1 |

**What is left:**
- At equal events per op, mode D now matches Caffeine; per delivered event it is ahead (8 M/s against 3.7 M/s with 1 writer).
- The remaining `putRemove_4t` gap is the second event, plus CPU saturation: 4 writers and 2 dispatchers on 4 vCPUs. There, our bounded queues reject 5–15 % of events (counted, and reported through `rejectItem`, D8), while Caffeine's unbounded `commonPool` queue absorbs them.
- The default `eventThreads = min(4, NCPU/2)` (2 here) measured best; 4 threads with 4 writers collapsed (8 busy threads on 4 vCPUs).

### 10.10 `reduceValuesSequential` at 1 K profiled (2026-11-26)

**Reproduced:** 6.51 µs/op for ours against 5.03 µs/op for the JDK map (−23 %, error under 1 %), with no TTL entries. At 1 M entries the gap is only −1 to −2 %, so it is a per-entry CPU cost, not memory traffic.

**What it was not:**
- a fixed cost per call (`readTick()` is a `null` check when the map has no wheel);
- allocation;
- inlining: `-XX:+PrintInlining` shows `BulkTask.advance` (210 bytecode bytes, against the JDK's 188) inlined in the final C2 code for both maps.

**What it was:** the expiry check in `BulkTask.advance`, measured by removing it.

*µs/op, LOWER is better*

| Variant of `BulkTask.advance` | µs/op | vs jdk |
|---|---|---|
| as committed (`if (!expiredAt(e.deadline, expiryTick)) return next = e; ... continue;`) | 6.51 | −23 % |
| A: no check at all (lower bound) | 5.01 | 0 % |
| B: `expiryTick == 0 \|\| !expiredAt(...)` | 5.57 | −11 % |
| C: two copies of the loop, chosen per call: the JDK loop when the snapshot tick is 0, the checking loop otherwise | **5.44** | −8 % |
| C with `expiryTick` made `final` | 5.44 | −8 % |

**Why:**
- Even a check that always short-circuits adds a load and a loop back-edge to the inner path of this tight loop, about 1.5 ns per entry on 4.6 ns.
- With C, the JIT inlines the JDK copy and keeps the checking copy as an out-of-line call. The remaining 0.4 ns per entry is the per-call branch and that call site.

**Change:**
- `BulkTask.advance` and `Traverser.advance` (iterators, sequential `forEach`, streams) now dispatch per call: `expiryTick == 0 ? advanceAll() : advanceLive()`.
- `advanceAll` is the unmodified JDK loop; `advanceLive` is the previous loop.
- A snapshot tick of 0 means the map had no wheel when the traversal started. Real deadlines are at least 1, and `expiredAt(d, 0)` is false for every node, so results are unchanged.
- Maps that use TTLs keep the per-node check.

**Results** (whole `IterationBenchmark`, 2 forks). *Δ vs jdk, positive = faster; the 1 K rows before → after.*

| 1 K entries | before | after |
|---|---|---|
| reduceValuesSequential | −23 to −28 % | **−8 %** |
| iterateValues | −4 to −8 % | −3 % |
| iterateEntrySet | −7 % | +15 % |
| forEachBiConsumer | −2 to −3 % | +9 % |

- The positive 1 K numbers are probably code-layout luck, not a real advantage.
- At 1 M entries the remaining 5–13 % on full iteration is memory traffic: our nodes are 40 B against 32 B (+25 % bytes per node, decision D3). Only `TimedNode` (phase 3) would remove it.

**New test:** `bulkOperationsHideExpiredEntriesBeforeTheyAreRemoved`.
- The older traversal test called `keySet()` first, whose `size()` drain physically removed the expired entries before the bulk checks ran, so a broken `BulkTask` path went unnoticed.
- The new test asserts that the expired entries are still in the table, then checks sequential and parallel `reduce`, `forEach`, `search`, and iteration.
- It fails if either `advance` always takes the JDK loop. 84 tests in total.

### 10.11 Lock-free pre-check for `putIfAbsent` and `computeIfAbsent` hits (2026-11-26)

**Starting point:**
- Caffeine's unbounded map beat the JDK map by +113 % on `putIfAbsent` hits (1 K entries, 4 threads) and +28 % on `computeIfAbsent` hits (§10.8). Ours was level with the JDK map.
- The JDK (and our copy) checks only the bin's first node without the lock. A hit on any other node takes the bin lock, and on hot keys four threads contend for it.

**First attempt, rejected: search the whole bin lock-free inside `putVal` and `computeIfAbsent`.**
- `computeIfAbsent` hits gained 15 %, but `putIfAbsent` hits got 16 % *slower* than the JDK map.
- `-XX:+PrintInlining` shows why: `putVal` (507 bytecode bytes; the JDK's is 432) is "hot method too big" to inline into `putIfAbsent`. Every hit paid a call into a large method, and the larger body made it worse.

**Chosen: a `get(key)` before the write path, as Caffeine does.**
- `putIfAbsent(k, v)` checks `v` for `null`, then returns `get(k)` if that is non-null; otherwise it calls `putVal`.
- `computeIfAbsent(k, f)` does the same after its own `null` checks.
- `get` is small, so the JIT inlines it, and a hit never enters the write path. The write path itself is unchanged (JDK code).

**Semantics are unchanged:**
- `get` treats an expired entry as absent (`liveValue`), so the locked path then replaces it as before.
- A hit was never a write: no event, no TTL change.
- A hit is linearizable at the read, as `get` is.
- A hit no longer reads the clock (`beginWrite`) or offers to run maintenance; reads never did either.
- A miss costs one extra lookup, which is cheap because it leaves the bin in cache.

**Results** (`--pollute`, 2 forks, 4 threads). *ops/µs, HIGHER is better; Δ vs jdk.*

| Benchmark | jdk | ours before | ours now | Caffeine |
|---|---|---|---|---|
| putIfAbsentHitConcurrent, 1 K | 447 | −4.7 % | **816 (+83 %)** | 951 |
| putIfAbsentHitConcurrent, 1 M | 27.5 | −1.9 % | **34.9 (+27 %)** | 36.4 |
| computeIfAbsentHit, 64 K | 145 | +6.8 % | **175 (+21 %)** | 155 |
| computeIfAbsentMissRemove, 64 K | 33.6 | −0.4 % | 33.9 (+1 %, ~) | 25.0 |

Ours now beats Caffeine on `computeIfAbsent` hits and is within 4–14 % of it on `putIfAbsent` hits.

**Tests:**
- `absentOnlyFastPathsSeeEveryNodeOfTheBinAndSkipExpiredOnes`: keys with one shared hash, in a chain bin and in a tree bin. Hits on non-first nodes return the value without calling the function; an expired node anywhere in the bin counts as absent.
- `absentOnlyFastPathsWithoutTtlsSeeEveryNodeOfTheBin`.
- The first test fails if the pre-check ignores expiry. 86 tests.

### 10.12 Physical-machine long run and randomized stress tests (2026-11-28)

**Long run** on an i7-3770 (4 cores / 8 hardware threads), same stages as §10.8, 8 benchmark threads. Results and tables: `docs/bench-results/2026-11-28-physical-long-run/`. The picture is the same as on the VM:
- the plain map is within error of the JDK map on mixed workloads;
- `putIfAbsent` hits are +84 % (§10.11);
- iteration over 1 K entries is level with the JDK map (§10.10);
- full iteration over 1 M entries is 9–13 % slower (larger nodes);
- single-thread `containsKey`/`getHit` are 3–12 % slower (the expiry check);
- factory-cache reads with a TTL are 4.1× faster than the plain map and 4.7–7.2× faster than Caffeine;
- unthrottled expiry churn is 2–3× Caffeine's rate.

**Stress tests** (new module `ochm-tests-stress`, package `org.ochm`, `-Dstress.seconds`, default 6):
- `modelCheckedWithoutTimekeeper` / `modelCheckedWithTimekeeper`. About 3/4 of the threads each own a key range and check every result of 13 random operations against a model:
  - the operations are get, put, put with TTL, putIfAbsent, remove, two replaces, compute (also deleting), computeIfAbsent, merge and setTtl, with random TTLs from 50 ms to 1.5 s or none;
  - an entry is accepted as either present or expired only inside its expiry window plus two ticks (plus a lag when the timekeeper runs);
  - the other threads write a small shared key range without checks;
  - listeners in SYNC_UNDER_LOCK and ASYNC modes replay their events into shadow maps, which must equal the map at the end;
  - all three listeners must see the same number of events, and the under-lock listener's expired count must equal the map's.
- `clearRacingWritersKeepsEventsConsistent`: `clear()` with per-entry events every 2 ms against writers; the shadows must equal the map.
- `removeChurnWithLongTtlKeepsTheIndexBounded`: full-speed put+remove from every thread with a 1 h TTL. The index and the intake are sampled every 500 ms and must stay within a constant of the live count. Any exception in a writer fails the test.

**Defects found** (only the last test; the model and event checks found none):
1. A compaction sweep could not finish under a high removal rate; the index grew to 76 M nodes for 10 k entries. Fixed by the compaction credit (§5.7).
2. The intake had no limit; with 7 writers and one drainer it caused an OutOfMemoryError within 2 s. Fixed by back-pressure (§5.8).

Each fix, undone on its own, fails the test within 1 s.

**Long stress run** (600 s per test, 2 440 s in total): about 4.1 billion model-checked operations in each model test (98 rounds), 5.75 billion operations with 169 k clears, and 6.0 billion put+remove with an index peak of 10 002 (live 10 000) and an intake peak of 124 K. All passed.

**Cost of the fixes** (rerun, ops/µs, higher is better): `Ttl.putRemove` per-entry 5.08 → 7.08 for the standalone map (sweeps now finish), other write rows unchanged within error, churn within run-to-run noise. 86 unit tests, 19 sample tests, 4 stress tests.

### 10.13 Interface-first API, `var`, javadoc review (2026-11-29)

**Interfaces.**
- New `ExpiringMap` (§6.3) declares the TTL API that was on the class and repeated in `Cache`. `Cache` now extends it and adds only its own members.
- Fields, parameters and return types now use interfaces wherever no class-only method is needed. Examples: `ConcurrentMap`, `List` and `Queue` fields in `CacheFactory`, `ListenerSupport`, `OrderStore` and the stress test; `ExpiringMap` in the rate limiter, the benchmark adapter (which no longer casts a `Cache` to the class) and the tests.
- The class stays where its constructors, bulk operations or package-private test hooks are needed.
- The benchmark adapter's interface calls are monomorphic: `Ttl.getHit` is unchanged (ocm 23.1, ocmCache 94.6 ops/µs, higher is better).

**Defect found by the review:** the factory's timekeeper work list (a `CopyOnWriteArrayList` of caches) used `addIfAbsent` and `remove`, which compare with `equals`. Maps are equal when their contents are, so:
- a cache whose index was created while it equalled a listed cache (for example, both empty) never joined the list;
- destroying a cache could remove a different, equal one.

The timekeeper then never drained those caches; their entries expired only through the caller fallback. Fixed: the list is held by identity (`addTimed` under the list's lock; `removeIf(m -> m == c)`). `timekeeperServesEqualCachesSeparately` fails with `equals` and passes with identity. 87 unit tests.

**`var`.**
- Applied to local variables in every module except `ObservableConcurrentHashMap`. That file is mostly unmodified JDK code, kept comparable with upstream, and our additions follow its style.
- Enhanced-for variables, int loop counters and try-with-resources became `var`.
- Other locals became `var` only where javac's Tree API showed that the declared type is exactly the static type of the initializer (259 declarations). This excludes diamond `new`, generic-method calls, conditionals, switch expressions and lambdas, whose types may come from the declaration.
- A local declared as an interface but initialized with a concrete object keeps the interface.

**Javadoc.**
- The class description now starts with what the fork adds (expiry, events, cost, differences from `ConcurrentHashMap`), then keeps the JDK's text.
- Two orphaned comments fixed (the `Ticker` constructor, `expiryStats`).
- `size`, `isEmpty`, `mappingCount` and `clear` document expiry and clear events.
- Every public member of the library is now documented; `javadoc -Xdoclint:all` reports no errors.

## 11. `CacheFactory`: several independent caches in one application

Modelled on Coherence's `CacheFactory.getCache(name)` and its cache-config name mapping. The factory is an **object, not only a static singleton**, so tests and separate subsystems can each have their own.

```java
public final class CacheFactory implements AutoCloseable {
    public static CacheFactory getDefault();                     // lazily created process-wide default (Coherence style)
    public static CacheFactory create(FactoryConfig cfg);        // an independent factory

    public <K,V> Cache<K,V> getCache(String name);               // same instance per name; config from matching scheme or default
    public <K,V> Cache<K,V> getCache(String name, CacheConfig<K,V> cfg);  // creates if absent; IllegalStateException if it exists with a different config
    public void defineScheme(String namePattern, CacheConfig<?,?> cfg);   // e.g. "session-*" → TTL 30 min (Coherence cache-mapping)
    public Set<String> cacheNames();
    public void destroyCache(String name);                       // clear and release, no per-entry events; listeners get cacheDestroyed()
    public void close();                                         // destroys all caches, stops factory-owned threads
}

public interface Cache<K,V> extends ConcurrentMap<K,V> {        // backed by the CHM fork
    String name();
    V put(K k, V v, Duration ttl);  /* ...TTL methods (§6)... */
    void addMapListener(MapListener<? super K,? super V> l /*, key | filter, lite, delivery */);
    int expireNow();  long nextExpiryDelay(TimeUnit u);
    CacheStats stats();                                           // §5.6
}

CacheConfig.<K,V>builder()
    .defaultTtl(Duration.ofMinutes(5))     // or EXPIRY_NEVER (default)
    .initialCapacity(1 << 16)
    .wheelSlots(4096).drainBudget(Budget.BATCH)
    .ticker(Ticker.system())
    .expiryScheduler(null)                 // §5.4
    .defaultDelivery(Delivery.SYNC_AFTER_LOCK)
    .keyType(String.class).valueType(Order.class)   // optional runtime type check
    .build();
```

| Decision | Rationale |
|---|---|
| Registry = a `ConcurrentHashMap<String, CacheImpl>`; `getCache` uses `computeIfAbsent` | Creation is race-free and lock-free on the lookup path, and the same name always returns the same instance. |
| **Caches are fully independent**: each has its own map, wheel, intake, cleanup status, listeners and stats | One cache's write load, expiry backlog or slow listener can never stall another. No locks are shared between caches. |
| **Threads are per factory, never per cache** (mode D dispatchers; §12's maintenance thread if approved) | A hundred caches must not create a hundred threads. Ignite uses one TTL worker for all caches, and Hazelcast shares event threads. |
| The factory is an instance, plus `getDefault()` | You get Coherence's convenience, but tests can use isolated factories and `close()` them. |
| Name patterns (`defineScheme`) | Coherence's `cache-mapping` without XML: configure families of caches once. |
| Config conflict → exception | This avoids silently returning a cache with a different TTL than the caller asked for. |
| Generics: unchecked by default, with optional `keyType`/`valueType` checks | The same trade-off Coherence `NamedCache` makes; the checks are opt-in because they cost a `Class.isInstance` per write. |
| `destroyCache` fires no per-entry events | Firing one per entry when tearing down a large cache is expensive. Listeners receive a single `cacheDestroyed` callback. |

---

## 12. The timekeeper thread (R5 relaxed; decided 2026-11-25)

The table below is the analysis that led to the decision. The settled design is in §12.1.

| Requirement that blocks it | Option | Expected gain | Cost / risk |
|---|---|---|---|
| **R5 (no threads for expiry)** | **One maintenance thread per factory**, shared by all caches, that runs cleanup every tick (Ignite's `ttl-cleanup-worker` model) | Writers never pay for cleanup, so the p99 spike of the "unlucky caller" (§5.3) disappears. EXPIRED events arrive on time even in idle caches, with no `ExpiryScheduler` needed. | One daemon thread per factory. Cleanup then runs concurrently with writers, which the design already supports. |
| **R5** | **A cached coarse clock**: the same thread writes a shared `volatile int nowTick` every ~16–32 ms, and reads and writes use it instead of calling `System.nanoTime()` | **The largest single gain.** A read of a TTL entry drops from a ~15–25 ns clock call to one volatile read (~1 ns) of a line that rarely changes. Writes save their clock read too. Valkey uses a cached `server.mstime`. Coherence `LocalCache` has an opt-in `setOptimizeGetTime(true)`, which reads `Base.getLastSafeTimeMillis()` (the last time any caller computed) instead of `getSafeTimeMillis()`. | Accuracy is one update interval, well inside a 268 ms tick. ~~Compute new deadlines with one extra tick of margin~~. **Corrected in §12.1:** a margin protects only against lag shorter than one tick, and a longer stall would make entries expire *early*. So writes keep the real clock, and only reads use the cached one. |
| R4 (lazy expiry) | Eager removal by the maintenance thread | Memory from expired entries is reclaimed promptly, and `size()` becomes accurate. | Only possible with the thread above. Reads still only hide entries. |
| (none: an internal choice) | Async-by-default event delivery (mode D for all listeners) | Write latency stops depending on listeners. | Slower for cheap listeners (§7.5), so it is not recommended as the default. |

### 12.1 Decided design

- **One daemon thread per `CacheFactory`**, named `<factory>-timekeeper`.
  - It starts lazily, on the first TTL write in any of the factory's caches (Hazelcast's "schedule after the first TTL" gate).
  - `close()` stops it.
  - It can be switched off with `FactoryConfig.timekeeper(false)`; the factory then falls back to the caller-thread mode (§5.2–§5.4).
- **Shared tick:** all caches of a factory share one time origin. The timekeeper publishes one factory-wide `volatile int nowTick`.
  - It updates it every **2²⁵ ns ≈ 34 ms** (tick / 8) using `LockSupport.parkNanos`.
  - Reads of a TTL entry do **one volatile read of a line that changes about 30 times a second**, instead of calling `System.nanoTime()`.
- **Which clock each path uses:**

  | Path | Clock | Effect |
  |---|---|---|
  | Reads (`get`, `containsKey`, traversers) | **cached** `nowTick` | Cheap. The cached tick is never ahead of real time, so an entry is never hidden early. It can stay visible ≤ ~34 ms longer when the thread is healthy, and longer if the thread stalls. |
  | Writes, `compute*`, cleanup | **real** clock (`Ticker`), once per operation (§3.2) | Deadlines are always computed from real time, so a stalled timekeeper can never make an entry expire **early**. Writes already pay more than a clock read. |

  The table's "+1 tick margin" is therefore not needed.
- **Cleanup:**
  - At every tick boundary, the timekeeper drains each cache that has due slots or `REQUIRED` set, with the normal budget (§5.3), round-robin across caches.
  - If any cache still has work left, it loops again without parking, as Ignite's `expiredRemains` does.
- **Caller threads become a fallback only.**
  - `maybeDrain` on a write runs only if `drainStatus == REQUIRED` **and** `lastDrainedTick < nowTick - 1`, meaning the timekeeper is more than a tick behind.
  - In normal operation, **no caller ever pays for cleanup.**
  - The `ExpiryScheduler`/pacer (§5.4) is not needed when the timekeeper is on.
- **Events:** EXPIRED events are produced on the timekeeper thread and delivered by the listener's mode: B runs on the timekeeper; D goes to the dispatchers. A slow mode-B listener delays cleanup, so recommend mode D for slow listeners.
- **Testing:** the timekeeper takes the factory's `Ticker`, and tests can step it by hand (`factory.advanceTime(...)`), with no real thread.

**Rejected no-thread variant** (Coherence's `setOptimizeGetTime`), kept for reference:
- Every operation that reads the real clock stores its result in a shared `lastTick`. Reads of TTL entries use `lastTick` instead of the clock.
- **The trade-off:** in a read-only period, nobody refreshes `lastTick`. Expired entries can then stay **visible** past their deadline, which weakens §5.5's "visibility is exact".
- Coherence ships this off by default. We would do the same: an opt-in, documented as "expiry can be late during write-free periods".

---

## 13. Decisions (confirmed 2026-11-25)

| # | Decision | Chosen |
|---|---|---|
| D1 | What a plain `put(k, v)` does to an existing entry's TTL | **Reset to the cache default** (expire-after-write). Keeping the old deadline stays available as `put(k, v, KEEP_TTL)`. |
| D2 | TTL argument convention | **`Duration` only**: positive = TTL, `ZERO`/negative = already expired, `EXPIRY_NEVER` constant, no argument = default. **No Coherence-style `long`-millis overload.** |
| D3 | Memory per entry | **+8 B in every `Node`** (32 → 40 B). `TimedNode` only if benchmarks justify it. |
| D4 | Listener API shape | **Our own `MapListener`/`MapEvent`**, Coherence-*shaped* (§7.1) but not bound to `com.tangosol.util` names or semantics. |
| D5 | Default event content | **Standard** (old and new values) by default; **lite** per registration. |
| D6 | Events for `clear()` | **Configurable, three options; default = no events:** `ClearEvents.NONE` (default), `ClearEvents.PER_ENTRY` (one DELETED(EXPLICIT) per entry), `ClearEvents.CLEARED` (one `entriesCleared` callback per `clear()`). |
| D7 | Default delivery mode | **B** (same thread, after the bin lock); D per listener or per cache. |
| D8 | When the mode-D queue is full | **Reject the incoming event** (it is not queued, the writer never blocks) and **raise a `rejectItem` event** to the affected listener, carrying the rejected event; counted in `rejectedEvents`. No `BLOCK`, no silent drop. |
| D9 | Timekeeper settings | Cached clock every **~34 ms** (tick/8); **caller-thread fallback cleanup on**. |
| D10 | Wheel shape | **Single-level**, 4096 slots. Hierarchical only if long TTLs dominate drain cost. |
| D11 | Tick size | **Fixed** 2²⁸ ns ≈ 268 ms. |
| D12 | `CacheFactory` configuration source | **Programmatic builders** only; config file later. |
| D13 | Monitoring | **`stats()`** now; JMX later. |
| D14 | Non-goals | **Kept out:** sliding/access expiry, size-based eviction, read events, before-change events. |
| D15 | Branch | **New branch `expiry-events`** from `perf-benchmarks`. |

---

## 14. In plain words: what was done and why

This section summarizes the whole work without the details. The sections above hold the details; the numbers come from the long run (§10.8).

### 14.1 The goal

Java's `ConcurrentHashMap` is fast because:
- reads never lock;
- writes lock only one small bin;
- nothing is shared between threads that does not need to be.

We wanted two cache features on top of it without losing that speed:
1. **Entries that expire** after a time-to-live (TTL), set for the whole map or per entry.
2. **Events**: a listener is told when an entry is inserted, updated, removed or expires.

So the rule for every decision was: **if a feature would make reads lock, make writes share a lock, or add work for maps that don't use the feature, find another way.**

### 14.2 What was built, and why each piece looks the way it does

**1. Each entry carries its own deadline (one `int`, +8 bytes per entry).**
- The deadline is stored in coarse steps ("ticks") of about a quarter second.
- *Why:* a 4-byte number is the cheapest possible marker. Coarse ticks keep the expiry index small: thousands of entries that expire in the same quarter second share one place.
- The price: an entry can stay around up to one tick longer than its TTL, but never shorter.

**2. Reads only hide expired entries; they never remove them.**
- *Why:* removing needs a lock, and lock-free reads are the most valuable property of the map.
- A read that finds an expired entry simply answers "not there". The entry is physically removed later by a write or by cleanup.

**3. The expiry index: per-thread "inboxes" feeding a wheel that only one thread at a time touches.**
- When a write sets a deadline, it pushes the entry onto one of several small lock-free stacks (one atomic step). Different threads use different stacks, so they don't collide.
- One thread at a time (the "drainer") moves those entries into a **timer wheel**: an array of 4096 slots, one per tick, like the hours on a clock face. Entries due at tick *t* sit in slot *t*.
- *Why:* writers never wait for each other or for the cleaner. The wheel needs no lock because only one thread works on it, and both adding and finding due entries cost O(1).

**4. The index holds "hints", and every hint is checked against the map before acting.**
- `ConcurrentHashMap` copies entries when it grows its table. An index that relied on the exact entry object would lose track of them.
- So when an entry looks due, the cleaner looks the **key** up in the map, under that key's bin lock, and acts on what it finds there.
- *Why:* this makes the index robust against resizes, tree conversions and concurrent updates, at the cost of one lookup per expiry.

**5. Cleanup runs on the threads that already use the map, in small bounded pieces.**
- At most once per tick, one writer becomes the drainer and processes due slots. Each run is capped (1024 entries or 1 ms), so no caller ever stalls for long.
- When there is more due work than one drainer can do (very fast inserts), due entries are packed into batches of 64. **Every writer that comes along takes one batch** ("shared expiry").
- *Why:* the requirement was "the map starts no threads of its own". Sharing the work means cleanup speeds up with the number of writers. That is how ours sustains 8–9 M inserts/s with expiry while staying bounded (Caffeine: 3–4 M/s).

**6. Removed entries are swept out of the index (added after the long run).**
- Removing an entry does not take it out of the wheel: the wheel's lists are one-directional, and only the cleaner may touch them.
- With long TTLs and many removals, these dead references piled up until memory ran out. The long benchmark found this.
- The cleaner now counts what the wheel holds. When the wheel holds more than about twice the live entries, it sweeps the wheel in small steps and drops the dead references.
- *Why this way:* writers pay nothing extra, and the sweep's cost is spread so that each removal costs a small constant amount on average.

**7. Events, with a choice of where the listener runs.**

| Mode | Where the listener runs | Why you'd pick it |
|---|---|---|
| A | On the writing thread, *while* the key's lock is held | Events for one key arrive strictly in order; the listener must be very fast |
| B (default) | On the writing thread, *right after* the lock is released | Cheap, keeps the lock short, the writer sees its own events immediately |
| D | On a few background threads owned by the `CacheFactory` | Slow listeners don't slow writers; events for one key still keep their order (one queue per key hash) |

- If a mode-D queue is full, the event is **rejected**: the listener is told what it missed, and a counter goes up. The writer is never blocked and nothing is dropped silently.
- *Why:* every listener style has a cost, and the right trade-off depends on the listener. Maps with no listeners pay only a `null` check.

**8. `CacheFactory`: several named caches, plus one optional "timekeeper" thread.**
- The factory creates and manages caches, the event threads (mode D), and a single timekeeper thread. About 30 times a second, the timekeeper stores the current tick, and every tick it cleans every cache.
- *Why:*
  - Reading the system clock on every read of a timed entry is what makes timed reads slow. With the stored tick, **timed reads in a factory cache are as fast as untimed ones**: about 100 ops/µs, 4.5× Caffeine.
  - Idle caches also get cleaned. Standalone maps (no factory) keep the no-thread behavior.

### 14.3 How it compares (long run, 4 CPUs)

| Aspect | Ours | Caffeine 3.3 | Coherence CE 26.1 |
|---|---|---|---|
| Plain map speed vs the JDK map | about equal (−3 to −9 % on some single-thread rows) | reads −2 to −16 %, writes −20 to −52 % | −36 to −98 % |
| Read of an entry with a TTL (factory cache, ops/µs, higher is better) | **~100** | 13–21 | 11 |
| Inserts with expiry, unthrottled (M/s, higher is better) | **8.3–9.6** | 2.9–4.2 | 1.8–2.2 |
| Extra memory per entry with expiry (bytes, lower is better) | **+8** | +40 | +79 |
| Background listener (ops/µs, higher is better; §10.9) | 3.9–15.4 | 3.8–15.2 | n/a |

**Where we are behind, and what is left to do:**
- **Background (mode D) listeners:** now level with Caffeine's at equal events per write. They are still 1.4× behind on put+remove with 4 writers (we send 2 events, Caffeine 1), and they reject events when writers saturate the CPU (§10.9).
- ~~`putIfAbsent`/`computeIfAbsent` on an existing key~~: done (§10.11). Hits now run at about `get` speed: +83 % and +21 % against the JDK map, level with or ahead of Caffeine.
- **Bulk iteration:** `reduceValuesSequential` on small maps is 8 % slower than the JDK map (was 28 %, §10.10). Full iteration over large maps is 5–13 % slower, because our nodes are 8 bytes larger.
- **Standalone maps** read the system clock on each timed read, so they are only as fast as Caffeine there.

**Confirmed on a physical machine (8 hardware threads, §10.12):** the same picture, with `putIfAbsent` hits at +84 % against the JDK map. A randomized stress test checked about 20 billion operations against models and event shadows. It found two ways memory could grow without limit when every thread removes entries at full speed, both now fixed:
- the cleanup of removed entries could fall behind; it now always does at least twice the incoming work;
- writers could outrun the single maintenance thread; a writer now does the maintenance itself when its queue is full, as Caffeine does.

### 14.4 What was deliberately left out

- **No expire-after-access:** it would turn every read into a write.
- **No size-based eviction:** it needs shared access-order bookkeeping, which is a hot spot.
- **No read events.**
- **No "before change" hooks.**

Each of these would cost the lock-free reads or the per-bin locking that made `ConcurrentHashMap` worth starting from (§1, §13 D14).
