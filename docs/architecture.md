# OCHM architecture and design

`ObservableConcurrentHashMap` (OCHM) is a fork of the JDK 25 `ConcurrentHashMap` (CHM). It adds
**per-entry expiry** and **change events**, plus a `CacheFactory` for named caches, while keeping
what makes CHM fast. This document explains the design from the ground up:
1. what a `ConcurrentMap` promises;
2. how CHM keeps those promises fast;
3. what we wanted to add, and the rule every addition had to obey;
4. step by step, how each addition was fitted into CHM, with the reason for every decision and what
   it costs.

For how to *use* OCHM (the API, recipes, best practices and pitfalls), see
[`developer-manual.md`](developer-manual.md).

**How to read it**
- **Part I (§1–2):** `ConcurrentMap` and CHM. Skip it if you know CHM's internals.
- **Part II (§3):** the goal, the requirements, and the rule.
- **Part III (§4–13):** the path from CHM to OCHM, one step per section. Every step has the same
  shape: what CHM has, the problem, the decision, why, and what it costs.
- **Part IV (§14–19):** the result. It covers the architecture in one picture, measurements, tests,
  the decision register, what is left out, and where the ideas came from.

**Conventions**
- A **tick** is 2²⁸ ns, about 268 ms.
- A **TTL entry** is an entry with a deadline.
- Decisions D1–D15 were confirmed on 2026-11-25 (§17).
- Measurements come from `docs/bench-results/`. Each table says whether higher or lower is better.
- `docs/design-history.md` is the original design document and development log. It holds the
  detailed measurements, the source-reading notes on other caches, and the history of each change.
  `SESSION-TRANSCRIPT.md` §1–46 cites its section numbers.

---

# Part I. The starting point

## 1. `ConcurrentMap` in Java 25

### 1.1 What the interface promises

`java.util.concurrent.ConcurrentMap<K,V>` (since Java 5) is a `Map` that many threads can use at
once without locking it themselves. It makes three promises:

1. **Thread safety.** Every method may be called concurrently, and no caller needs a lock.
2. **Atomic check-then-act.** Steps that need "read, decide, write" on a plain map are single atomic
   calls (§1.2).
3. **Safe publication.** Anything a thread did before putting an object into the map as a key or
   value *happens-before* whatever another thread does after reading or removing that object. A
   thread that gets a value therefore sees it fully built.

### 1.2 Atomic compound operations

| Method | Atomic meaning |
|---|---|
| `putIfAbsent(k, v)` | insert only if there is no mapping; otherwise return the existing value |
| `remove(k, v)` | remove only if k is mapped to v |
| `replace(k, v)` | replace only if k is mapped |
| `replace(k, old, new)` | replace only if k is mapped to old: a compare-and-set on one key |
| `computeIfAbsent`, `computeIfPresent`, `compute`, `merge` (Java 8) | compute the new value from the old one and store it, as one step |
| `getOrDefault`, `forEach`, `replaceAll` (Java 8) | concurrency-safe versions of the `Map` defaults |

The interface implements the Java 8 methods as defaults, using the four primitives above in retry
loops.
- **Nulls:** these defaults assume that `get` returning `null` means "absent". A `ConcurrentMap`
  that holds null values must therefore override them.
- **Stronger atomicity:** an implementation can also override them to be fully atomic. CHM does
  this, and runs the function at most once, under a lock (§2.7).

### 1.3 Iteration and aggregate methods

- **Weakly consistent traversal.** Iterators and spliterators reflect the map at some point at or
  after their creation, may or may not show concurrent changes, and never throw
  `ConcurrentModificationException`.
- **Estimates.** While other threads write, `size()`, `isEmpty()` and `containsValue()` are
  estimates. They are fine for monitoring, not for control decisions.

### 1.4 Implementations in the JDK

| Class | Structure | Order | Typical cost | Use |
|---|---|---|---|---|
| `ConcurrentHashMap` | hash table of bins (§2) | none | O(1) | the general-purpose concurrent map |
| `ConcurrentSkipListMap` | lock-free skip list | sorted by key (a `ConcurrentNavigableMap`, so also a `SequencedMap` since Java 21) | O(log n) | ranges, ordered scans |

Both reject `null` keys and values, so `null` always means "no mapping".

### 1.5 What Java 25 adds around it

The interface and CHM's algorithm have not changed since Java 8. Two platform changes matter for
this project:
- **Virtual threads no longer pin on `synchronized`** (JEP 491, JDK 24). CHM's bin locks are
  `synchronized` blocks. A virtual thread that blocks on one now unmounts, as it would on a
  `ReentrantLock`. OCHM keeps `synchronized` bin locks for the same reasons CHM uses them (§2.3).
- **Compact object headers** (`-XX:+UseCompactObjectHeaders`, a product option since JDK 25, off by
  default) shrink an object header from 12 to 8 bytes, which changes node sizes (§5).

### 1.6 What it leaves out

A `ConcurrentMap` keeps entries until someone removes them, and tells nobody about changes. Caches
need both:
- entries that **expire** after a time-to-live (TTL);
- **notifications** when entries change or expire.

OCHM fills that gap (§3).

---

## 2. How `ConcurrentHashMap` works

### 2.1 A table of bins

```
table: Node[]   length a power of two, created on the first insert
  [0]  null
  [1]  Node(k1) -> Node(k7)      a bin: a short linked list
  [2]  TreeBin                   a bin with many collisions: a red-black tree
  [3]  ForwardingNode            this bin has moved to the new table (resize in progress)

Node { final int hash; final K key; volatile V val; volatile Node next; }      32 bytes
```

- **Indexing.** The bin index is `spread(key.hashCode()) & (n - 1)`. `spread` XORs the high 16 bits
  into the low ones, so small tables still use them.
- **Growth.** The table doubles when it is three-quarters full.
- **Short bins.** With random hashes, the number of nodes per bin follows a Poisson distribution
  with a mean of about 0.5:
  - 61 % of bins are empty;
  - 30 % hold one node;
  - a bin of 8 has a probability of about 6 × 10⁻⁸.
- **Special nodes** have negative hashes: `MOVED` (−1, forwarding), `TREEBIN` (−2) and `RESERVED`
  (−3, a placeholder during compute). Normal code tests `hash < 0` once and branches.

### 2.2 Reads never lock

`get(k)` performs four steps:
1. a volatile read of `table`;
2. an acquire read of the bin's head (`tabAt`);
3. a walk along `next`, comparing hash and key;
4. a volatile read of `val`.

There is no lock, no CAS and no write.
- **Why it is safe:** a node is fully built before a CAS or a locked store publishes it, and `val`
  and `next` are volatile. A reader therefore sees either the old state or the new one, never a
  mix.
- **Why it scales:** readers never contend with each other or with writers. This is CHM's main
  strength.

### 2.3 Writes lock one bin

- **Empty bin:** the new node is CASed into the slot, with no lock. This is the most common insert.
- **Non-empty bin:** the writer synchronizes on the bin's **first node** and checks that it is still
  the first node (otherwise it retries). Then it changes the list.
- **Why the first node as the lock:**
  - there is no separate lock object per bin, which saves memory;
  - builtin monitors are cheap when uncontended, and per-bin locks almost always are: two threads
    working on different keys share a bin with a probability of about 1 / (8 × entries).
- **The cost:** a slow `equals` or compute function stalls the other writers of the same bin, never
  the whole map.

### 2.4 Tree bins for collisions

- **When:** a bin that reaches 8 nodes (`TREEIFY_THRESHOLD`) in a table of at least 64 bins becomes
  a `TreeBin`. In a smaller table, the table grows instead.
- **What:** a red-black tree, ordered by hash, then by `compareTo` if the keys are `Comparable`. It
  turns back into a list at 6 nodes.
- **Why:** lookups in a crowded bin become O(log n) instead of O(n), which also bounds lock hold
  times against bad or hostile hash codes.
- **Readers never block on a tree:** while a writer restructures it, they walk the tree's `next`
  links instead.

### 2.5 Resizing together

- **Start:** when the count passes `sizeCtl` (0.75 × n), a thread allocates a table twice the size
  and starts **transferring** bins, from the top index down.
- **Sharing the work:** threads claim strides of at least 16 bins (`transferIndex`), so several of
  them move different parts at once. A writer that meets a moved bin **helps** (`helpTransfer`)
  instead of waiting.
- **Readers:** a moved bin's slot holds a `ForwardingNode`, and a reader that meets one continues in
  the new table. Nothing blocks.
- **Copying:** each bin splits into a list that stays and a list that moves up by n.
  - Tail nodes that keep their order are reused; the others are **copied**.
  - About one node in six is copied when a table doubles.
- **Consequence for OCHM:** a node object is not a stable identity. Code that keeps a reference to a
  node may later hold a stale copy, and OCHM's expiry index must allow for that (§8.5).

### 2.6 Counting without a hot spot

- **The problem:** a single atomic counter would be a cache line that every writer hits.
- **What CHM does instead** (it counts the way `LongAdder` does):
  - a CAS on `baseCount`;
  - on contention, a cell of a `CounterCell[]` array, chosen by the thread's random probe;
  - each cell is padded (`@Contended`) so that no two share a cache line.
- **Consequences:**
  - `size()` sums the cells, which is why it is an estimate;
  - under contention, the resize check (which needs the sum) runs only when an insert goes into a
    bin that already held two or more nodes, so most inserts never read the sum.

### 2.7 Atomic compute

- **Under the lock:** `computeIfAbsent`, `compute`, `computeIfPresent` and `merge` run the user's
  function under the bin lock. The function therefore runs at most once, and its result is stored
  atomically.
- **Empty bin:** a locked `ReservationNode` holds the slot while the function runs.
- **The function must not write to the same map.** CHM detects some such recursive updates and
  throws `IllegalStateException`.

### 2.8 Traversal and bulk operations

- **One `Traverser` for all traversals.** Iterators, spliterators, the views (`keySet`, `values`,
  `entrySet`), `toString`, `equals` and `hashCode` all walk the table with it. It follows forwarding
  nodes into the new table and keeps a small stack, so it neither skips nor repeats bins during a
  resize.
- **Bulk operations** take a `parallelismThreshold`. These are `forEach`, `search` and `reduce`, with
  key, value, entry and `ToLong`/`ToInt`/`ToDouble` forms. Above the threshold they split into
  `ForkJoinPool.commonPool()` tasks, each one a `Traverser` over a range of bins.
- **Other features:**
  - `mappingCount()`: the size as a `long`;
  - `newKeySet()`: a concurrent set;
  - `keySet(defaultValue)`: a set view that can add;
  - a serialized form compatible with the segmented map of Java 5–7 (an unused `Segment` class still
    exists for that).

### 2.9 The design principles, in one table

These are the properties OCHM must keep. Part III checks every decision against them.

| # | Principle | How CHM achieves it |
|---|---|---|
| P1 | Reads take no lock and write nothing | volatile and acquire reads of table, bins, `val`, `next` |
| P2 | A write locks at most one bin, never the map | CAS into an empty bin; `synchronized` on the first node otherwise |
| P3 | No shared hot spot | per-bin locks; striped, padded counter cells |
| P4 | O(1) expected work per operation | hashing; tree bins bound the bad case to O(log n) |
| P5 | No allocation beyond the node itself | intrusive bins: the node is the list element |
| P6 | Resizing never blocks readers, and writers help | forwarding nodes, strided transfer (nodes get copied) |
| P7 | Weakly consistent, non-blocking traversal | `Traverser` over the live table |
| P8 | Atomic compound operations | the compute family runs under the bin lock |
| P9 | Small nodes | 4 fields, 32 bytes |
| P10 | Machinery appears only when it is needed | lazy table, counter cells only on contention, trees only on collisions |

---

# Part II. The goal

## 3. What we set out to build

### 3.1 Features

1. **Expiry.** Each entry may have a time-to-live: a map-wide default that each write can override.
   An expired entry behaves exactly as if it were absent.
2. **Events.** Listeners for all entries or for one key are told about inserts, updates, explicit
   removals and expiries.
3. **Named caches.** A `CacheFactory` creates and manages independent, named caches, and owns the
   few threads they share.

### 3.2 Requirements

| # | Requirement | Why |
|---|---|---|
| R1 | Local, in-process map only | no clustering: the problem stays a data-structure problem |
| R2 | Each entry stores its own deadline; a default TTL with per-entry override | per-entry TTLs are common (sessions, tokens, rate-limit windows) |
| R3 | Deadlines rounded to buckets of about a quarter second | a coarse index stays small for big caches, and nobody needs millisecond-exact expiry from a cache |
| R4 | Lazy expiry: expired entries are invisible at once and removed later | removal needs a lock, and reads must stay lock-free (P1) |
| R5 | A standalone map creates no threads; a factory may own one timekeeper thread and a few event threads | a library map should not start threads behind the user's back; a factory explicitly owns its resources |
| R6 | Events on insert, update, explicit removal and expiry; none on reads | read events would turn reads into writes |
| R7 | No "before change" events (no veto or modify hooks) | they would run user code inside every write's critical section |
| R8 | Keep CHM's performance properties (§2.9) | they are the reason to start from CHM |
| R9 | A `CacheFactory` for several independent, named caches | one application, many caches, shared threads |

R5 at first said "no threads at all". It was relaxed on 2026-11-25 to allow factory-owned threads
(§10.6, §11.3).

### 3.3 The rule

> **Reads observe; writes and maintenance mutate.** If a feature would make a read write, make a
> write take a map-wide lock, or make maps that don't use the feature pay for it, it has to be built
> another way.

Every step in Part III applies this rule.

### 3.4 Non-goals, and why

| Left out | Why |
|---|---|
| Expire-after-access (sliding expiry) | every read would have to write a new deadline, which loses P1 |
| Size-based eviction (LRU, LFU) | needs shared access-order bookkeeping on reads: a hot spot (P3) and reads that write (P1) |
| Read events | reads would allocate and call user code |
| Before-change events | user code inside every write's lock |
| Persistence, clustering | outside R1 |

### 3.5 Fork, not wrap

There are two ways to add expiry to CHM: wrap it, or fork it.

| | Wrap (Caffeine: its nodes are the *values* of an internal `ConcurrentHashMap`) | Fork (OCHM) |
|---|---|---|
| Where the deadline lives | in a wrapper object stored as CHM's value | in CHM's own node |
| Memory per entry with expiry | +40 B for Caffeine (§15) | **+8 B** |
| How writes check expiry | outside CHM's bin lock: under the wrapper's own lock, or with an extra map call | **inside the bin lock that the write already holds** |
| Reads | `get`, unwrap, check | `get`, check: the same single lookup |
| Cost of the approach | none on CHM | a fork to maintain; must use `jdk.internal` APIs as CHM does (`--add-exports`); must survive CHM copying its nodes (§8.5) |

**Atomicity decides it.**
- **With a wrapper**, a write that meets an entry that has expired but is still present needs a
  second step to treat it as absent. It must lock the wrapper and re-check, or remove the entry
  through another map call.
- **In the fork**, the expiry check runs under the same lock as the write, for every write method,
  with no second step.

**Where the fork lives.** The whole fork is one file, `ObservableConcurrentHashMap.java`.
- CHM's internals (`Node`, table access, `Traverser`, the bulk tasks) are nested classes.
- Most of the file is unmodified JDK code. Keeping it in one file keeps it comparable with the
  upstream source.
- The fork's own code follows the JDK's style for the same reason.

---

# Part III. From CHM to OCHM, step by step

| Step | § | CHM has | OCHM adds | Main reason |
|---|---|---|---|---|
| 1 | §4 | no notion of time | `int` ticks of 2²⁸ ns; one clock read per operation | cheap to store and compare; groups deadlines |
| 2 | §5 | node with hash, key, val, next (32 B) | a `TimedNode` subclass, with a deadline and an index link, only for entries with a TTL (40 B) | no side table, no allocation, nothing extra for plain entries |
| 3 | §6 | lock-free reads | the same reads, which also hide expired entries | keep P1 |
| 4 | §7 | per-bin locked writes | "expired = absent", decided under the same lock; JDK code when unused | atomicity (P8); no cost when unused (P10) |
| 5 | §8 | nothing finds entries by time | an expiry index in shards: striped lock-free stacks feeding single-owner timer wheels | find due entries in O(1), with no shared lock (P2–P5) |
| 6 | §9 | — | maintenance on the callers' threads: gated, budgeted, shared | no threads (R5), bounded latency |
| 7 | §10 | — | listeners that run under the lock, after it, or on factory threads | per-key order without slowing writers |
| 8 | §11 | — | `CacheFactory`: registry, timekeeper, dispatchers | many caches, few threads |
| 9 | §12 | `ConcurrentMap` | `ObservableMap` ← `ExpiringMap` ← `Cache` | callers program against interfaces |
| 10 | §13 | serial form, `size`, `equals` | remaining TTLs in the serial form; equality over live entries | correct behaviour at the edges |

---

## 4. Step 1: Time as ticks

**CHM** has no clock.

**Problem.** Expiry needs "now" and "deadline", and compares them on every read of a TTL entry.
Both must be cheap to store (in every node), cheap to compare, and robust.

**Decision.**
```
TICK_SHIFT = 28                                 2^28 ns ≈ 268 ms per tick
origin     = ticker.read() at construction      the caches of one factory share the factory's origin
tick(now)  = ((now - origin) >>> 28) + 1        ticks start at 1; 0 means "never expires"
deadline   = ceil((now - origin + ttl) / 2^28) + 1
expired   <=> deadline != 0 && tick(now) >= deadline
```

**Why**
- **A monotonic clock.** A `Ticker` supplies time. The default reads `System.nanoTime()`, which
  never jumps when the wall clock changes. Tests supply a manual `Ticker`.
- **`int` ticks.**
  - 4 bytes fit into the node's existing alignment padding (§5).
  - 2³¹ ticks of 268 ms last about 18 years from the map's creation. Longer TTLs saturate to
    "never".
- **Ticks of 2²⁸ ns.**
  - A power of two, so converting time to ticks is a shift, not a division.
  - Close to Coherence's 256 ms buckets.
  - Coarse enough that all entries due in the same quarter second share one wheel slot (§8).
- **Rounded up.** The deadline is the first tick boundary at or after "write time + TTL". An entry
  is therefore **never** hidden before its TTL, and at most one tick (268 ms) after it. Coherence
  rounds down and can expire entries up to 255 ms early; we chose the opposite on purpose.
- **Tick 0 means "never".** A never-expiring entry has `deadline == 0`, so the read check `d != 0`
  fails before any clock read.
- **One clock read per operation.**
  - A write, a compute or a drain reads the ticker once. It uses that tick both to check existing
    entries and to compute the new deadline.
  - This is Valkey's per-command time snapshot. A key cannot expire half-way through an operation,
    and a write reads the clock at most once.

**Cost**
- Expiry is accurate to one tick.
- Ticks of different standalone maps are not comparable; they never need to be.
- A single map instance running longer than about 18 years would need wrap-safe comparisons.

---

## 5. Step 2: A deadline in the nodes that need one

**CHM:** `Node { final int hash; final K key; volatile V val; volatile Node next; }`, 32 bytes.

**Problem.** Every entry needs a deadline, and the expiry index (§8) must link entries without
allocating anything.

**Decision.** Plain entries keep the JDK's `Node`. An entry with a TTL is a **`TimedNode`**, a
subclass with two more fields:
```java
static class TimedNode<K,V> extends Node<K,V> {
    int deadline;                         // expiry tick; 0 = never; a plain field (see below)
    volatile TimedNode<K,V> nextExpiry;   // link in the expiry index; null = not indexed
}
```

Object sizes measured on JDK 25.0.5. *Bytes, LOWER is better.*

| Layout | compressed oops (heap ≤ 32 GB) | no compressed oops (heap > 32 GB) |
|---|---|---|
| JDK `Node`, and OCHM's plain entries | **32** | **40** |
| OCHM `TimedNode` (entries with a TTL) | 40 | 56 |

**Why**
- **In the node, not in a side table.** A side map from key to deadline (Hazelcast 5's design) costs
  a second lookup on every read and about 64 B per TTL entry.
- **Only entries with a TTL pay.** This was the original layout's one real cost: until 2026-11-30
  both fields sat in every `Node` (decision D3). Plain entries then cost +8 B (+16 B above 32 GB),
  full iteration over 1 M entries was 9–13 % slower, and on a 36 GB heap the larger nodes caused
  full GCs under put/remove churn. Valkey uses the same idea: its expire field exists only when a
  flag is set.
- **An intrusive link.** With `nextExpiry`, the node itself is an element of the expiry index's
  lists, so indexing an entry allocates nothing (P5).
- **A plain `deadline`, ordered through `val`.** Three rules make it safe without a volatile read on
  every `get`:
  - a new node's deadline is set in its constructor, before the publishing CAS or locked store;
  - an existing node's deadline changes only under the bin lock, with a volatile store **before**
    its `val`;
  - readers load `val` (volatile) **then** `deadline` (plain).

  A reader of a plain `Node` reads no deadline and no clock at all (`liveValue`).
- **The read check is kept small and skippable** (measured 2026-12-01).
  - **Small enough to inline:** `liveValue` stays under HotSpot's 35-byte `MaxInlineSize`, with the
    timed part in `timedValue`. At 48 bytes it was not inlined at colder call sites, such as chain
    walks, and plain reads were 8–10 % slower.
  - **Skipped without TTLs:** in a map without an expiry index, even the `instanceof TimedNode`
    test is skipped. At 1M entries that test alone made `containsKey` 18 % slower.
  - **Why skipping is safe:** the index is created before the first `TimedNode` is stored, and it
    is never removed. The index field and the node links are volatile, so a reader that sees a
    `TimedNode` also sees the index. Traversals already used the same rule (`readTick`).
- **`TreeNode` extends `TimedNode`.** Tree bins are rare, so their nodes are always timed-capable and
  never need replacing. `ForwardingNode`, `TreeBin` and `ReservationNode` are plain.
- **Giving a plain entry a TTL replaces its node** (`store()`, under the bin lock). This happens with
  `setTtl`, a TTL write, or a default-TTL write on an entry written with `EXPIRY_NEVER`.
  - **The swap:** a `TimedNode` copy with the new value and deadline takes the old node's place,
    with the same `next`. A predecessor's `next` is set, or the bin's head is replaced.
  - **Readers:** a reader that already reached the old node may return its old value, as with any
    read racing a write. It never sees the entry twice or not at all.
  - **Replacing the head:** the head is the bin's lock, and another thread can lock the new head as
    soon as it is published. So the under-lock events (§10.4) fire first, and every caller records
    its events before calling `store()`. The new value is first stored in the old head itself, so
    an under-lock listener that reads the map sees the new value, as it does for every other write
    (review, 2026-12-05). The old node has no deadline, so a reader that gets the value from it only
    misses the TTL for that instant.
  - **No way back:** a `TimedNode` whose TTL is removed keeps its class, with deadline 0.
- **Copies keep their class.** `transfer`, `untreeify` and `readObject` create a `TimedNode` for an
  entry with a deadline and a plain `Node` otherwise (`copyOf`, `newNode`); treeify and tree
  transfer carry the deadline into the `TreeNode`.
- **Type safety against memory corruption.** The index fields are accessed through `Unsafe` offsets
  of `TimedNode`. Used on a plain `Node`, they would address another object's memory. So every
  index structure (intake stacks, slots, overdue list, due batches, the end sentinel) is typed
  `TimedNode`, and the three `Unsafe` accesses take `TimedNode` arguments: the compiler rejects the
  mistake.

**Cost**
- One type check per read of an entry (`instanceof TimedNode`), instead of a field read.
- On the rare replacement, one allocation.
- Entries with a TTL cost the same as before.

---

## 6. Step 3: Reads only hide expired entries

**CHM:** reads are lock-free (P1).

**Problem.** A read that finds an expired entry must report "absent". Removing the entry would need
the bin lock, which would turn reads into writes.

**Decision.** Reads **hide** expired entries and never remove them.

### 6.1 Point reads

`get`, `containsKey` and `getOrDefault` run the JDK lookup unchanged, then return
`liveValue(node)`:
```java
V v = p.val;          // volatile read
int d = p.deadline;   // plain read, at least as new as v
return (d == 0 || !expiredOnRead(d)) ? v : null;
```
- **No deadline, no clock.** An entry without a deadline never reads the clock.
- **Where "now" comes from.** `expiredOnRead` gets the current tick from `tickForRead()`. That is the
  factory's cached tick if the factory has a timekeeper (one volatile read, §11.3), and
  `ticker.read()` otherwise.
- **Who offers to run maintenance.** An **expired hit** has already paid for the clock read, so it
  also offers the lock-free part of maintenance (`drainOnRead`, §9.1). It never removes an entry,
  because the reader may hold a bin lock. A live hit or a miss never does either.

### 6.2 Traversals

**One snapshot per traversal.** Every traversal takes one tick snapshot when it starts and skips
every node expired at that tick. This covers iterators, spliterators, views,
`forEach`/`search`/`reduce`, `containsValue`, `toString`, `equals` and `hashCode`.

**Two copies of the loop.** The traversal chooses between them once per call:
- **`advanceAll`**: the unmodified JDK loop. It runs when the snapshot is 0, which means the map had
  no expiry index when the traversal started (no TTL was ever set).
- **`advanceLive`**: the same loop with the expiry check, for all other traversals.

**Why two loops.** Even a check that always passes added a load and a branch to the tightest loop
in the map. `reduceValuesSequential` over 1 K untimed entries was 28 % slower than the JDK map with
a single loop, and is 4–8 % slower with two (§15).

**Why hiding is right**
- It keeps P1 and P7: no lock, no write, no blocking.
- It is how Valkey's read-only replicas treat expired keys: hide them, don't delete them.
  Hazelcast and the Valkey primary delete on read only because one thread owns all their data, and
  a concurrent map has no such owner.

**Cost**
- Hidden entries still use memory until they are removed (§9), and `size()` may still count them
  (§9.7).
- In a standalone map, a read of a TTL entry calls `System.nanoTime()` (about 15–25 ns). That is why
  factory caches use a cached tick (§11.3).
- A read that races with a write to the same key may return the value being replaced, exactly as in
  CHM.

---

## 7. Step 4: Writes treat expired entries as absent

### 7.1 Under the bin lock

**CHM:** every write method finds the key's node under the bin lock.

**Decision.** At that point, using the single tick read for the whole operation, an expired node
counts as **absent**:

| Operation | When it meets an expired entry |
|---|---|
| `put`, `putIfAbsent` | **reuses the node** for the new value and deadline (the size stays the same); reports DELETED(EXPIRED), then INSERTED |
| `replace` (both forms), `computeIfPresent` | unlinks it and does nothing else: there was "no mapping" |
| `remove(k)`, `remove(k, v)` | unlinks it, reported as an expiry, not as an explicit removal; returns `null` |
| `computeIfAbsent`, `compute` | the function sees "absent"; a non-null result reuses the node, `null` unlinks it |
| `merge` | stores the given value, as for an absent key |

**Why**
- **Atomic (P8).** The decision "expired, so absent" and the write that depends on it happen under
  one lock. No other thread can see or change the key in between.
- **Each expiry is reported exactly once.** Only the thread that unlinks or reuses the node under
  the lock reports it as expired. Every other path then finds the node gone or live (§8.5).
- **No extra lock.** The write already holds the bin lock, so the check is one comparison.

### 7.2 TTL arguments and the update policy

| Argument | Meaning |
|---|---|
| none: `put(k, v)`, `compute`, `merge`, ... | the map's default TTL, counted from now (expire-after-write, D1) |
| a positive `Duration` | that TTL; beyond about 18 years it saturates to "never" |
| `ExpiringMap.EXPIRY_NEVER` | never expires (deadline 0) |
| `ExpiringMap.KEEP_TTL` | keep an existing entry's deadline; a new entry gets the default |
| `Duration.ZERO` or negative | **already expired**: nothing is inserted, and a live entry is removed and reported as DELETED(EXPIRED) |

**Why**
- **Every write resets the TTL (D1).** Coherence's `LocalCache` and Caffeine's `expireAfterWrite` do
  this, and it is what users expect from "TTL since the last write". Keeping the old deadline is
  available explicitly with `KEEP_TTL`, like Valkey's `SET … KEEPTTL`.
- **`Duration` only (D2).** Coherence-style `long` sentinels (0 = default, −1 = never) would clash
  with "zero means already expired". Named `Duration` constants, compared with `equals`, cannot be
  mistaken for real TTLs.
- **An already-past TTL deletes** (Valkey's `checkAlreadyExpired`). "This entry should already be
  gone" is reported as an expiry, so listeners see one kind of event for it.
- **Adjusting a TTL.** `setTtl(k, ttl)` changes a live entry's deadline without changing its value
  and without an event. `getTtl(k)` returns the remaining TTL, rounded up to the tick.

### 7.3 Untimed fast paths

**Problem.**
- The timed write path made the hottest methods bigger: `beginWrite`, deadline handling, event
  recording, `afterWrite`.
- The JIT then stopped inlining parts of them, and the first version cost 5–9 % on untimed `put`
  and `remove`.

**Decision.**
- **JDK code while unused.** While a map has no default TTL, no expiry index and no listeners,
  `putVal` and `replaceNode` run the **unmodified JDK code**. One check of three fields chooses the
  path.
- **Hand-over.** The untimed path can meet a node with a deadline, but only in a race with the map's
  first TTL write. It then **backs out before changing anything** and redoes the operation on the
  timed path.
- **Always-inlined guards.** On the timed path, `beginWrite` and `afterWrite` are tiny guards that
  the JIT always inlines. The real work is in `beginTimedWrite` and `afterTimedWrite`, which untimed
  operations never call.
- **No allocation for plain operations.** `beginWrite` returns `null` for an operation that has no
  deadline and no listener. Otherwise one small `WriteOp` holds the operation's tick, its deadline
  and its events.
- **No allocation for timed writes without listeners either** (2026-12-05). Such an op is never
  written after it is created: every later write to an op (events, mode-D lane, a listener's
  `Error`) happens only when listeners exist. So `sharedOp` caches one immutable op per thread
  stripe in each map (16 references apart, so stripes do not share a cache line), and reuses it
  while the tick, the deadline and the `KEEP_TTL` flag match. With a default TTL that is almost
  every write in a tick; per-entry TTLs that differ per write miss and allocate as before. Writes
  with listeners always get their own op, which mode D queues as the event item.
  - **Why it mattered:** the per-write op was garbage allocated between consecutive `TimedNode`s,
    so a freshly filled TTL map spread its nodes over about twice the memory. Iterating 1M such
    entries ran 1.5–3.5× the JDK map's time; it is now 1.07–1.26× (§15).

**Why.** P10: a feature nobody uses should cost a few predictable branches, not a different shape
of code. After this change, most benchmark rows are within error of the JDK map, and
single-threaded micro-benchmarks are 3–12 % slower (§15).

### 7.4 Lock-free hits for `putIfAbsent` and `computeIfAbsent`

**CHM** checks only the bin's first node without the lock. A hit on any other node takes the bin
lock, and threads that hit hot keys contend for it.

**Decision.** Both methods first call `get(key)`. If it returns a value, that is the answer, with no
lock and no write. Otherwise they take the normal write path.

**Why**
- **The semantics are unchanged.** `get` treats an expired entry as absent, so that entry still goes
  to the locked path, which replaces it.
- **`get` is small and inlines.** A first attempt searched the whole bin inside `putVal` instead.
  That made `putVal` too big to inline, and it was 16 % slower.
- **The result.** Caffeine does the same. Compared with the JDK map (4 threads):
  - `putIfAbsent` hits on 1 K keys are 83 % faster;
  - `computeIfAbsent` hits are 21 % faster (§15).

  A miss pays one extra lookup, of a bin that is then in the cache.

---

## 8. Step 5: An index of deadlines

**CHM:** nothing finds entries by time.

**Problem.** Something must find expired entries in order to remove them. It must do so:
- without scanning the whole map;
- without a shared lock on the write path;
- without allocating;
- and despite CHM copying its nodes.

### 8.1 Options

| Option | Used by | Write cost | Memory per TTL entry | Finding due entries |
|---|---|---|---|---|
| Scan the table with a resumable cursor | Valkey keys, Hazelcast (over its side map) | none | 0 B | the cost grows with **all** entries, and most visits find nothing |
| TTL-only side map | Hazelcast 5 | an extra map write per TTL write | ≈ 64 B | a scan of the side map |
| Sorted index (B+tree, skip list) | Ignite | O(log n), a remove and an insert on every update | 32–48 B, plus an allocation | O(due) |
| FIFO in write order (fixed TTL only) | Caffeine `expireAfterWrite` | one append to a shared tail | 16 B | O(due), but no per-entry TTLs |
| **Hashed timer wheel, fed by striped lock-free stacks** | Netty, Caffeine (variable expiry), Coherence buckets, Valkey hash-field TTL | **one CAS on a per-thread stripe** | **8 B** (`nextExpiry`) | **O(due)** |

**Decision: the wheel.**
- Its work is proportional to what is actually due.
- A write costs one uncontended CAS.
- It reports expiry on time, which events need (R6).

### 8.2 Structure

```
writers (any thread), one CAS each           the drainer (one thread at a time)
             |                                          |
             v                                          v
intake: IntakeHead[S]                     transfer: detach each stack (getAndSet),
  S = power of two >= CPUs, at most 64,   then move its nodes, with plain writes,
  padded; each is a Treiber stack     ->  into slots[deadline & 4095]
  linked through Node.nextExpiry
slots:   Node[4096]       one slot per tick; one revolution = 4096 ticks ≈ 18 min   (drainer only)
overdue: Node             nodes already due when they were transferred              (drainer only)
due:     DueBatch stack   due nodes handed off for removal; any thread may pop one  (§9.3)
```

- **One link, one list.** A node is in exactly one place: nowhere (`nextExpiry == null`), an intake
  stack, a slot, or the overdue list. A shared `EXPIRY_END` sentinel ends every list, so "indexed"
  simply means `nextExpiry != null`.
- **Created lazily.** The index (`ExpiryIndex`) is created by the map's first TTL write, with a CAS
  on the `index` field. A map that never sees a TTL has no index and no stripes (P10).

**Shards: several filing and draining threads** (added 2026-11-30)
- **Layout.** The index is split into up to 8 **shards**, each a complete wheel as described above:
  its own intake stripes, slots, overdue list, due batches, drain status and compaction.
  - **How many:** one shard per 4 CPUs, a power of two; so 1 on up to 7 CPUs (the original layout),
    and 4 on 16 CPUs.
  - **Created on first use:** a map written by one thread has one shard.
  - **Configurable per cache:** `CacheConfig.Builder.expiryShards(n)` (1, 2, 4 or 8; 0 = the
    default). Each shard costs 16–34 KB, so a cache written by many threads on a large machine can
    take about 270 KB for its index. Many small TTL caches should use 1. Standalone maps use the
    default, as they use the default `wheelSlots`.
- **Which shard.** A writer files into the shard chosen by its thread probe (high bits; the low
  bits pick the stripe), and drains that shard first. So different writers file and drain in
  parallel instead of all waiting for one drainer.
- **Why it stays correct whichever shard holds a node.**
  - A node is in at most one list: filing claims the node itself (CAS on `nextExpiry`), whichever
    shard the caller chose.
  - Expiry re-checks by key under the bin lock (§8.5).
  - Compaction judges a node by the table alone (§9.4).
  - So a node re-filed by another thread may land in another shard, harmlessly.
- **No starvation.** One write in four scans every shard from a random start, not only the writer's
  own (§9.1).
  So a shard nobody writes to any more is still drained, even while every writer's own shard has
  work.
- **No cycles.** A thread owns at most one shard at a time. A thread inside a drain never waits for
  another drain and never starts a nested one (§9.1).
- **Writers read as little shared state as possible.**
  - Each timed write reads a shard's drain gate (`drainStatus`, `lastDrainedTick`) and its due
    stack (`due`). Those fields first shared cache lines with counters that the drainer updates
    for every node it moves (`indexed`, `compactCredit`).
  - With 16 threads inserting with a TTL, reading them took about half the profile samples, and
    loading reached only 11 M inserts/s.
  - They now sit on their own padded cache lines (`WheelGate`; `@Contended` is ignored outside
    `java.base`). A write reads only its own shard, except on the 1-in-4 random scan.
  - Loading then reached 20.5 M inserts/s, against 8.9 on master.
- **Why not one wheel with parallel workers.** The single-owner wheel is what makes the slots
  lock-free and the "clear, then re-check" rule simple. Keeping each shard single-owner keeps every
  proven property of one wheel, and adds parallelism only between shards.

**Why a lock-free hand-off feeding a single-owner wheel**
- **Writers never touch a slot.** Otherwise, thousands of writers using the same TTL would all hit
  the same slot: a classic hot spot. Instead:
  - each writer pushes onto **its own stripe**, chosen by the same per-thread probe that CHM's
    counter cells use (P3);
  - the stripes are padded, so no two share a cache line.
- **The wheel needs no atomics.**
  - Only the thread that holds the drain (`drainStatus == PROCESSING`, §9.1) touches the slots.
  - Claiming the drain status (a CAS) and releasing it (a volatile write) hands the slots from one
    drainer to the next.
  - Netty's `HashedWheelTimer` (an MPSC queue feeding worker-owned buckets) and Caffeine (a write
    buffer feeding a wheel under `evictionLock`) use the same split.
- **Memory.** Per shard: 16 KB of slots plus about 280 B per stripe (the stripes are split across
  the shards). Per entry with a TTL: the `TimedNode`'s extra fields (§5).

### 8.3 Filing, and the race rule

**File (a writer, after the bin lock: `file`).**
- If the node has a deadline and is not indexed, the writer claims it with a CAS of `nextExpiry`
  from `null` to `END`, then pushes it onto its stripe.
- The CAS ensures a node is filed at most once, even if two threads try.

**Unindex (the drainer: `unindex`), "clear, then re-check".** When the drainer drops a node that no
longer has a deadline:
1. it sets `nextExpiry = null` (a volatile store);
2. it re-reads `deadline` (a volatile load);
3. if the deadline is now non-zero, it files the node again.

**Why this rule holds.**
- A writer does the opposite order: it stores `deadline` (volatile), then checks `nextExpiry`.
- With these two orders (a Dekker-style handshake), at least one side sees the other's write, so
  **a node with a deadline is never left unindexed**.
- The CAS ensures the node is filed only once.

### 8.4 Writes never move nodes: re-file on drain

| Write | Index work on the write path |
|---|---|
| insert with a TTL | file the node (one CAS) |
| an update that **extends** the deadline (the normal case) | **none**: the writer stores the new deadline. When the old slot comes due, the drainer finds the node not yet due and moves it to its new slot |
| an update that **shortens** the deadline | none: reads hide the entry on time (they compare the deadline, not the slot); the physical removal and the event wait for the old slot |
| TTL removed (`EXPIRY_NEVER`) | none: the drainer drops the node when its slot comes due |
| removal | none: the drainer, or compaction (§9.4), drops the stale reference |

**Why**
- A writer cannot move a node in a wheel it does not own.
- Moving a node on every update is exactly the write-path cost that sorted indexes pay (Ignite
  removes and inserts a B+tree row on every update).
- Re-filing at drain time, as Caffeine's `TimerWheel` does, replaces that with no write-path work
  and one extra visit later.

**Long TTLs.** A deadline more than one revolution (18 min) away lands in a slot that comes round
earlier. The drainer finds the node not yet due and re-files it in the same slot.
- A 1-hour TTL is visited 3–4 times.
- A 1-day TTL is visited about 80 times.

Each visit is O(1). A hierarchical wheel would cut these visits (§18).

### 8.5 Validate by key

**Problem.**
- CHM copies nodes during resizes and tree conversions (§2.5), so the index may hold the **old
  copy** while the table holds a new one.
- Either copy may also be stale for other reasons: the entry was removed, or updated.

**Decision.** The index holds **hints**. To expire a due reference r, `expireKey(r)`:
1. looks up r's **key** in the current table, following forwarding nodes;
2. locks that bin and finds the live node for the key;
3. re-checks the live node's deadline against the drain's tick;
4. if the node has expired, unlinks it, decrements the count and records DELETED(EXPIRED);
5. if it is live but not indexed (a copy made by `transfer` or `treeify`), files the live node.

**Why**
- **Correct in every race.** Resizes, tree conversions, concurrent updates and removals are all
  handled, without changing CHM's copying code (P6).
- **Standard practice.** Caffeine and Ignite also re-check under the lock before removing.
  - Caffeine can compare node identity, because its node is CHM's *value*, which CHM never copies.
  - Ours is CHM's own node, so we must match by key. That is the price of forking, and only the
    drain pays it.
- **A drain inside a compute.** A compute function can read the map, and the read can find an
  expired hit and start a drain. That drain may reach the bin this thread already holds.
  - Monitors are reentrant, so changing that bin would corrupt the compute that is still running.
  - `expireKey` detects this (`Thread.holdsLock`) and re-files the reference for a later drain.

---

## 9. Step 6: Maintenance without threads

**Problem.** Some thread must run the drain, and a standalone map may not start threads (R5).
Maintenance must not keep any caller waiting for long, and must keep up with any write rate.

### 9.1 The gated single drainer

```
maybeDrain(nowTick):                    called by timed writes, after their bin lock is released
    if due batches are waiting: expire one batch                (shared expiry, §9.3)
    s = drainStatus                                             IDLE | REQUIRED | PROCESSING
    if s != PROCESSING and (s == REQUIRED or nowTick > lastDrainedTick):
        if CAS(drainStatus, s, PROCESSING):                     at most one drainer; others skip
            done = drain(nowTick, budgets)
            drainStatus = done ? IDLE : REQUIRED                hands the wheel to the next drainer

drainOnRead(nowTick):                   called by expired read hits and size()/isEmpty()/mappingCount()
    if s != PROCESSING and nowTick > lastDrainedTick and CAS(...):
        drain without removing anything: transfer, walk, hand off due nodes, compact
```

| Caller | Does it run maintenance? |
|---|---|
| a write in a map with TTLs or an index | yes, in full: it has already read the clock, and holds no bin lock by then |
| a `get` hit on a **live** entry, or a miss | **never**: the hottest paths stay untouched |
| a `get` hit on an **expired** entry | only the lock-free part, at most once per tick |
| `size()`, `isEmpty()`, `mappingCount()` | only the lock-free part, at most once per tick |
| a writer of a factory cache | only when the timekeeper is at least 2 ticks behind (the fallback, §11.3) |
| `nextExpiryDelay()` | never waits for it: while a drain runs, it returns 0 ("may be due now") |

**Why**
- **At most once per tick in steady state.** The `lastDrainedTick` gate costs one volatile read per
  write.
- **Nobody waits.** A thread that loses the CAS simply continues.
- **An interrupted drain resumes on the next call** (`REQUIRED`), even within the same tick. A fully
  drained wheel is not looked at again until the tick changes. This is the 3-state version of
  Caffeine's `drainStatus`.
- **Reads never remove entries and never wait** (fixed 2026-11-30, after a deadlock).
  - **The rule:** removing an entry locks its bin. A thread may already hold a bin lock when it
    reads: the `ConcurrentHashMap` contract lets compute functions read the map, and listeners that
    run under the lock read it too.
  - **What went wrong before:** reads used to run full maintenance. Two compute functions on two
    bins, each reading an expired entry, then removed entries in each other's bins, and each waited
    for the bin lock the other held.
  - **The other path:** `nextExpiryDelay()` used to wait for a running drain. Called from such a
    function while the drainer (on a factory cache, the timekeeper) waited for that function's bin,
    it deadlocked, and every cache of the factory stopped expiring.
  - **Now:** reads do only the lock-free part, and hand the due entries off (§9.3). The next write,
    the timekeeper or `expireNow()` removes them. `expireNow()` still waits for a running drain, so
    it must not be called while holding a bin lock: a compute function counts as holding one.

**With several shards** (§8.2, added 2026-11-30)
- **Choosing a shard.** The gates above apply per shard. A write takes at most one batch of due
  entries and runs at most one drain. Three writes in four look only at the writer's own shard;
  the fourth scans every shard from a random start, using the thread's own generator, so there is
  no shared counter. Every shard with work is therefore reached by any writer with probability
  at least 1/4 per write.
  - **Without the random scan,** a writer whose own shard always had work never reached the
    others. A shard nobody wrote to any more then kept its expired entries for good (without a
    timekeeper). `ShardTest` reproduces this; the random scan fixes it.
- **No drain waits inside a drain.** A per-thread counter (`DRAINING`, a JDK `int[]`, so it pins no
  class loader) records that the thread is inside a drain of any shard of any map. Such a thread
  never waits for another drain (`expireNow`, `nextExpiryDelay`), never starts a nested one, and
  skips back-pressure.
  - **Why:** listeners run inside drains and may call into maps. If map X's expiry listener called
    `Y.expireNow()` and Y's called `X.expireNow()`, the two drains waited for each other. This was
    already possible on one shard per map; `ShardTest` reproduces it.
- **Whole-map operations visit one shard at a time,** never holding two: `expireNow`,
  `nextExpiryDelay` (the earliest over all shards), `expiryStats` (summed), and the timekeeper's
  pass.

### 9.2 Bounded work per run

**Budgets.** A drain stops at whichever comes first:
- **1024 nodes** visited (`drainNodeBudget`);
- **1 ms** (`drainTimeBudget`), checked every 16 nodes so that the clock is rarely read.

**What a drain does**, in order (`drain`):
1. **transfer** every intake stack into the slots (not budgeted: O(1) per node, no locks);
2. **walk** the overdue list, then every slot from `lastDrainedTick + 1` up to now:
   - drop nodes that have no deadline;
   - re-file nodes that are not yet due;
   - hand due nodes off in batches;
3. **expire** the handed-off batches until none is left or the time budget is spent;
4. **compact** one step if the index holds too much garbage (§9.4).

**When a budget runs out,** the walk records where it stopped (`lastDrainedTick`, and the rest of
the slot is put back), and the status stays `REQUIRED`.

**Why**
- **No unlucky caller.** "Expire 5 M entries at the 1-hour mark" must not land on one caller.
- **The numbers follow other systems.**
  - 1 ms matches Valkey's fast expire cycle and Hazelcast's scan cap.
  - 1024 nodes matches Caffeine's 1000 per cycle and Ignite's 1000 per pass.
  - Valkey and Hazelcast also check the clock only every 16 items.
- **Manual test clocks.** The node cap also bounds a drain under a manual test clock, which never
  advances by itself.
- **Configurable.** Both budgets are per-cache settings (`CacheConfig`).

### 9.3 Shared expiry

**Problem.** The first comparison run (2026-11-26) found it:
- one drainer did all the removals (bin lock, unlink, events), at most 1024 per drain;
- four writers inserting at full speed outran it;
- the backlog grew until the heap was full.

**Decision.** The drainer still owns the wheel, but it no longer removes entries on its own.
1. The drainer **unindexes** each due node and adds it to a `DueBatch` of 64; full batches go onto a
   lock-free stack.
2. The drainer removes batches until the stack is empty or its time budget runs out.
3. **Every timed write that finds the stack non-empty pops one batch and removes it**
   (`helpExpire`, at most 64 keys).
4. `expireNow()` empties the stack.

**Why**
- **Removal is safe on any thread,** because `expireKey` validates by key under the bin lock.
- **Throughput grows with the writers.** Sharing the removals spreads them over the writers, and
  each writer's extra work is bounded and happens only when expiry work is waiting.
- **The result:** 7–9.6 M inserts/s with 1 s TTLs, sustained, against 2.5–4.2 M/s for Caffeine
  (§15).

### 9.4 Index compaction

**Problem.** The long run (2026-11-26) found it.
- Removing an entry does not unlink its node from the wheel: the slot lists are singly linked, and
  only the drainer touches them.
- A removed node therefore stays indexed, with its key and value, until its slot comes due.
- Under put/remove churn with long TTLs, the index grows with "removal rate × TTL". At 7 M
  removals/s with a 1-hour TTL, a 2 GB heap fills in seconds.

**Decision.**
- **Count.** The drainer counts the nodes in the wheel (`indexed`). Only the drainer updates the
  count, so writers pay nothing.
- **Sweep.** A **sweep** starts in a shard in either of two cases:
  - the shard alone holds more than `2 × size + max(slots, 4096)` nodes. At most `size` of them
    can be live, so more than half are garbage;
  - or the index, counted over all shards, holds more than `2 × size` plus `max(slots, 4096)` for
    each shard in use, and this shard has grown by that slack since its own last sweep.

  The growth condition stops a shard with little garbage from sweeping again and again while the
  garbage sits in another shard. Alone it was not enough (review, 2026-12-05): removed nodes stay
  counted in the index, so after a sweep at a high level a shard never grew past it again once most
  entries were removed, and the dead nodes, with their keys and values, stayed until their
  deadlines. The first case catches that, and with one shard it is the original single-wheel rule.
  The sweep walks every slot,
  one budgeted step per drain, and unlinks a node when:
  - the node has no deadline;
  - its key is absent;
  - or its key maps to another node that is itself indexed or has no deadline.
- **Keep.** The sweep keeps live nodes, and originals that stand in for an unindexed copy made by a
  resize. Those are resolved by key when they come due (§8.5).
- **Compaction credit.** The stress test (2026-11-28) found a second problem.
  - **Fix:** every node the intake moves into the wheel adds 2 to a credit, and the next sweep step
    may visit that many extra nodes, exempt from the time budget.
  - **The failure without it:** with every hardware thread doing put+remove, new nodes with the same
    TTL kept arriving at the head of the slot the sweep was in. The sweep never reached the end of
    that slot, and the index grew to 76 M nodes for 10 k entries.

**Why**
- **Writers pay nothing.**
- **O(1) amortized per removal.** A sweep costs O(index + slots), and starts only after at least
  `size + max(slots, 4096)` garbage nodes have accumulated.
- **Every sweep finishes.** With the credit, compaction always does at least twice the inflow.
- **Mistakes are harmless.** The checks are conservative: an error can only leave some garbage for
  the next sweep, never drop a live entry's reference.

**Measured at large scale.** With 50 M live entries under full-speed put+remove churn (1 h TTL,
36 GB heap), the live heap swings between the entries' own size and about 1.8× it.

**Earlier sweeps, tried and rejected (2026-11-30).**
- **What was tried:** starting at garbage above half the entries, and visiting 4 nodes per filed
  node instead of 2.
- **Gain:** the peak dropped by a quarter: 155 → 116 B per entry, below Caffeine's 124.
- **Cost:** put+remove throughput fell 13–15 % in a controlled A/B, because the extra visits run
  on the single drainer thread.
- **Decision:** throughput was preferred, so the settings above stay.
- **Measurements:** `docs/bench-results/2026-11-30-large-heap-g1/` (addendum).

### 9.5 Intake back-pressure

**Problem.** The stress test found it: the intake stacks have no limit. Seven writers pushing faster
than one drainer could transfer caused an `OutOfMemoryError` within 2 s.

**Decision.**
- **Count.** Each stripe keeps an approximate push count (`pending`). It is plain and racy, and the
  transfer resets it.
- **Act.** A write that leaves its stripe above **16 384** nodes does one of two things:
  - it runs a drain itself, which empties every stripe;
  - or, if another thread is draining, it yields until that drain ends, **for at most 1 ms**.
- **Where.** This happens after the bin lock is released. With several shards (§8.2) the count, the drain
  and the wait are per shard: a writer waits only for its own shard.

**Why**
- **Same idea as Caffeine.** Caffeine bounds its write buffer and makes a writer do the maintenance
  when the buffer is full.
- **No deadlock.** The 1 ms cap prevents a deadlock with a drainer that waits for a lock the writer
  holds (a listener writing under an outer bin lock). A drainer's own nested writes never wait.
- **Normal workloads never reach the limit.** Reaching 16 K pushes on one stripe between two drains
  takes more than 60 K timed writes per second on that stripe, even if drains ran only once per
  tick.

### 9.6 Explicit hooks and counters

| Method | Purpose |
|---|---|
| `expireNow()`, `expireNow(budget)` | removes everything due now (or up to a budget) on this thread, like Coherence's `evict()` or Caffeine's `cleanUp()`. Waits for a concurrent drain; returns 0 when called from a listener inside a drain. Must not be called from a compute function or an under-lock listener (§9.1) |
| `nextExpiryDelay(unit)` | time until the earliest indexed entry may be due: 0 if work is due now, `Long.MAX_VALUE` if nothing is indexed. It may be early, never late. It never waits: while a drain runs it returns 0. An application can use it to schedule `expireNow()` itself |
| `expiryStats()` | entries expired, drain runs, and runs that hit a budget. If the last keeps rising, maintenance is falling behind |

**Why.** Without a timekeeper, an idle map removes nothing. These methods give the application
control without the map owning a thread.

### 9.7 What "lazy" means for users

- **Visibility is prompt.**
  - An expired entry is hidden from every read from the first tick boundary at or after its
    deadline.
  - On a factory cache, reads use the cached tick (§11.3). That adds up to one clock interval (about
    34 ms), or more if the timekeeper stalls, but never makes an entry disappear early.
- **Removal, and the expiry event, can come later.**
  - Both happen when the entry is physically removed: by a write that meets it, by a drain, or by
    `expireNow()`.
  - In an idle standalone map, that can be long after the deadline. A factory cache's timekeeper
    removes the entry within about a tick.
  - Valkey and Coherence's `LocalCache` behave the same way. Hazelcast reports expiry on the read
    that finds it, which needs a single owner thread.
- **`size()` may count expired entries** not yet removed: as a read, it never removes any (§9.1). On
  a factory cache the timekeeper removes them within about a tick; on a standalone map, the next
  write does. Under concurrency it is an estimate anyway, as in CHM.

---

## 10. Step 7: Change events

### 10.1 Listeners and events

```java
public interface MapListener<K,V> {                  // every method defaults to doing nothing
    void entryInserted(MapEvent<K,V> e);
    void entryUpdated (MapEvent<K,V> e);
    void entryDeleted (MapEvent<K,V> e);             // explicit removal, or expiry (e.isExpired())
    void entriesCleared(ObservableMap<K,V> source);  // clear() with ClearEvents.CLEARED
    void rejectItem   (MapEvent<K,V> e);             // not done: mode D queue full, or map full (§10.9)
    void cacheDestroyed(ObservableMap<K,V> source);  // the factory destroyed the cache
}
// MapEvent: id (INSERTED | UPDATED | DELETED), key, oldValue, newValue,
//           cause (EXPLICIT | EXPIRED), isSynthetic(), isExpired(), getSource()
```

- **Scopes.** A listener can register for all entries (`addMapListener`) or for one key
  (`addKeyListener`). **Lite** registrations get events without the old and new values.
- **A copy-on-write registry.** Registrations are an immutable `ListenerSupport` snapshot, replaced
  on every add or remove: registering is rare, dispatching is hot.
  - A write finds the interested registrations with one array read.
  - It does one hash lookup more, only when per-key registrations exist.
- **Listener failures never corrupt the map.**
  - A `RuntimeException` is caught and logged.
  - An `Error` (`AssertionError`, `StackOverflowError`, ...) is caught at the delivery boundary.
    The other listeners still get the event, and the map completes the write's bookkeeping:
    indexing, counting and removal. Only then is the `Error` rethrown to the thread that made the
    change. On the timekeeper and event threads it is logged.
  - A write's maintenance can expire other keys and so run their listeners. An `Error` from those
    is added to the write's own (as suppressed) and rethrown at the same point; neither hides the
    other. A write dropped by the maximum size is still counted and reported through `rejectItem`
    when its maintenance throws.
  - At most 8 failures are added to one `Error` as suppressed, and the same instance never twice:
    a listener that throws one shared `Error` instance must not grow its suppressed list with
    every write.
  - When a timekeeper drain fails, the next pass retries it, but only after the usual park, so a
    failure that keeps recurring cannot make the timekeeper spin.
  - Before 2026-11-30 an `Error` escaped at once. That left entries never indexed for expiry (so
    never removed), counts wrong, and, during `clear()` or an expiry drain, entries that were
    never removed.

**Why this shape.**
- Coherence's `MapListener`/`MapEvent` model, in which an expiry is a synthetic delete, is well
  known. We kept its shape but not its package or semantics (D4).
- Events carry values by default; lite is chosen per registration (D5).

### 10.2 What each operation reports

| Operation | Events |
|---|---|
| `put`, `put(…, ttl)` | INSERTED or UPDATED; over an expired entry: DELETED(EXPIRED), then INSERTED |
| `putIfAbsent` | INSERTED if it inserted (an expired entry counts as absent) |
| `replace` (both forms), `replaceAll` | UPDATED for each replaced entry |
| `computeIfAbsent`, `computeIfPresent`, `compute`, `merge` | INSERTED, UPDATED or DELETED(EXPLICIT), depending on the outcome; nothing if nothing changed |
| `remove` (every form, including views and iterators) | DELETED(EXPLICIT) |
| a write with an already-past TTL | DELETED(EXPIRED), if a live entry existed |
| expiry (a drain, a write that meets the entry, `expireNow`) | DELETED(EXPIRED), exactly once per entry |
| `clear()` | depends on `ClearEvents` (§10.7) |
| `setTtl` | nothing, unless it removes the entry |
| reads | nothing (R6) |

Each write records **at most two events** in its `WriteOp`, under the bin lock:
1. the expired entry it removed or reused;
2. its own change.

### 10.3 Where listeners run: modes A, B and D

| Mode (`Delivery`) | Runs | Order | Use it for |
|---|---|---|---|
| **B** `SYNC_AFTER_LOCK` (the default, D7) | on the writing thread, just after the bin lock is released | the writer's own program order; when two threads write one key, their events may arrive in either order | cheap listeners, including ones that write to the map |
| **A** `SYNC_UNDER_LOCK` | on the writing thread, before the bin lock is released | strict per-key order | very fast listeners that do not touch the map |
| **D** `ASYNC` | on one of the factory's dispatcher threads | strict per-key order, per cache | slow listeners (I/O, logging); writers never wait for them |

**Why three modes**
- **Under the lock (mode A).** It gives perfect order, but a slow listener stalls the bin. A
  listener that writes to another bin can deadlock with one that does the reverse. Mode A is
  therefore opt-in only.
- **After the lock (mode B).** It is safe and cheap: a direct call while everything is still in the
  CPU cache. That makes it the default.
- **On another thread (mode D).** It takes the listener's time off the write path. But the hand-off
  (an allocation, a queue, sometimes a wake-up) costs more than a cheap listener. The estimated
  crossover is about 1 µs of listener time.
- **One mode per registration.** All events of a registration go through one mode, so a listener
  never sees one key's events out of order because they took two paths.

### 10.4 Per-key order

**Problem.** Modes A and D promise that a key's events arrive in the order of its writes. The bin
lock orders those writes, so the events must be taken while the lock is held, **and before another
thread can lock the same bin**.

**Decision.** The under-lock hook (`lockedHook`: deliver mode A, enqueue mode D) runs at the earlier
of two points:
- as the last step inside the lock;
- **before any change of the bin's head node.**

**Why the head node matters**
- **The bin lock is the head node** (§2.3). Once a new head is published, another thread can lock
  it and report on the same key before us.
- **Empty bins.** Inserting into an empty bin normally needs no lock (a CAS). When some registration
  needs the hook, the new node is locked *before* the CAS publishes it, so a later write to the key
  (which must lock that node) cannot report first.
- **Reservations.** `computeIfAbsent` and `compute` on an empty bin run the hook before their node
  replaces the reservation.

The randomized event test replays mode-A events from many threads into a model. With the head-change
rule reverted, it failed 4 runs out of 5.

### 10.5 Mode B: flattening

If a mode-B listener writes to a map, the events of that nested write are **queued** on the thread.
They are delivered after the current listener returns, never recursively.
- This bounds the stack depth and keeps one thread's events in program order.
- Valkey's post-notification jobs follow the same idea.

**Cost.** The common path costs one `ThreadLocal.get` and two array stores.
- The `ThreadLocal` holds one small array per thread, created once and never removed.
- The queue is allocated only when a listener writes during a delivery, and dropped when that
  delivery ends, so a burst never leaves a large array behind.
- The first version set and removed a `ThreadLocal` and allocated a queue on every write. Removing
  that took mode B from 7.8 to 13.1 ops/µs (put+remove, one thread, higher is better).

**Only JDK types per thread** (fixed 2026-11-30).
- The per-thread value is an `Object[]` holding a flag and an `ArrayDeque`. OCHM objects are in it
  only while a delivery runs.
- It used to be an object of an OCHM class. That pinned OCHM's class loader in every long-lived
  thread that delivered an event: in an application server, a pooled worker kept an undeployed
  application's class loader alive.
- `ClassLoaderReleaseTest` checks this.

### 10.6 Mode D: the dispatcher

**Threads**
- There are `eventThreads` per factory, by default `min(4, max(1, CPUs/2))`. They are named
  `<factory>-events-<i>` and run as daemons.
- They are **shared by all the factory's caches**, and created on the first `ASYNC` registration in
  any of them.

**Lanes**
- Each thread drains one bounded multi-producer queue, of 8192 slots by default.
- A key's events go to the lane `hash(cache seed, key.hashCode())`, reduced to the thread count. One
  key of one cache therefore always uses one thread.

**Enqueue under the lock, wake after it**
- A write enqueues its `WriteOp` inside the under-lock hook, so the queue order is the lock order
  (§10.4).
- The `WriteOp` carries both of the write's events as one item: both are queued, or both are
  rejected.
- The write wakes the lane only after releasing the lock, and only if the lane is parked. There is
  never a system call under a lock.

**A full lane (D8)**
- The item is rejected; the writer never blocks.
- After the lock, the writer counts the rejected events (`CacheStats.rejectedEvents`) and calls
  `rejectItem(event)` on each affected registration. The listener thus knows that it has a gap for
  that key.
- Blocking would tie writers to listener speed. Running the listener on the writer instead would
  break per-key order.

**Queue details**
- Producers claim a slot with one CAS and store with release.
- The producer index, the consumer fields and the `parked` flag each sit on their own cache line.
- Producers cache the queue bound, so they rarely read the consumer's index.
- The consumer spins 64 times, then yields 16 times, then parks.
- A writer unparks only if it wins a CAS on `parked`, so each park costs at most one unpark.

Before these changes, writers made 7–25 unpark calls for every actual park. With them, mode D went
from 1.97 to 3.92 ops/µs with one writer, level with Caffeine's 3.75 (higher is better;
`design-history.md` §10.9).

**Control**
- `CacheFactory.flushEvents(timeout)` waits for everything queued before the call.
- `destroyCache` waits up to 5 s for a cache's queued events before `cacheDestroyed`.
- `destroyCacheNow` discards them.

### 10.7 Events for `clear()`

Configurable per map or cache (D6):
- **`NONE`** (the default): no event; `clear()` costs what it costs in CHM.
- **`PER_ENTRY`**: one DELETED per entry (EXPIRED for entries that had already expired), collected
  bin by bin under each bin's lock.
- **`CLEARED`**: one `entriesCleared` call per `clear()`.

**Why.** One event per entry is what a mirror needs, but it is expensive for big maps and useless to
most listeners, so the user chooses.

### 10.8 Cost when nobody listens

- One volatile read (`listeners == null`), folded into the fast-path check of §7.3.
- No event objects and no `WriteOp`.
- With listeners but no `ASYNC` registration, a write pays two more field checks.

### 10.9 Maximum size: reject, never evict (added 2026-12-01)

**The requirement.** A map or cache can have a maximum size. A full map evicts nothing. It drops
writes that would add an entry and tells listeners through `rejectItem`.

**Behaviour.**
- **What is dropped:** a write that would **add** an entry while `size() >= maxSize`. That covers
  `put`, `putIfAbsent`, `computeIfAbsent`, `compute` and `merge` on an absent key, the TTL
  overloads, and `putAll` entry by entry. A dropped write stores nothing, and the caller sees an
  ordinary result: `null`, as if the key had been absent. This is silent rejection, the user's
  choice over throwing.
- **What always proceeds:** updates of existing keys, removals, and writes over an **expired**
  entry of the same key, which reuse its node and do not change the size.
- **How it is reported:** `rejectItem(event)` on every registration for the key, in **every**
  delivery mode, on the writing thread, after the bin lock. The event has id `ENTRY_INSERTED`,
  cause `MAP_FULL` (`isMapFull()`), the key and the value that was not stored.
  `rejectedInsertCount()` counts them.
- **Per operation:**
  - `computeIfAbsent` does **not** call its function when the map is full, so a loader is not run
    for nothing. Its event carries no value.
  - `compute` must call its function to know whether it inserts; a non-null result is then
    dropped. A null result is no insert and is not reported.
- **Setting the limit:** `setMaxSize(n)` on any map, at any time, or `CacheConfig.Builder.maxSize(n)`;
  0 means none. Lowering the limit below the current size removes nothing. It is serialized, and
  all entries are restored, even above it.

**Design decisions.**
- **Approximate, not exact (the user's choice).** An exact limit needs a shared reservation
  counter: one contended atomic operation per insert and per removal. The check reads the map's
  existing striped counter instead. That sum is not a snapshot, so concurrent inserts can overshoot
  by a few entries per writing thread. Measured with 8 writers on a 20,000 limit: 1–6 over.
- **Summing only near the limit.** Summing reads every counter cell, each written by another thread.
  Done on every insert, it made bounded inserts 2–3× slower (40 → 13 M/s without TTLs).
  - Within 4,096 entries of the limit, every insert sums exactly.
  - Farther away, an insert trusts `sizeSeen`, a recent sum that one insert in 64 refreshes (each
    thread's own random choice).
  - `sizeSeen` can only be too low by the inserts since its refresh. More than 4,096 of those
    happen first with probability about e^-64.
  - It can be too high after removals, which only means summing.
  - `setMaxSize` and deserialization seed it, because the map may already be near its new limit.
- **The checks sit where a node would be created:** the empty-bin CAS, the chain tail, and the tree
  bin (absent key only). So updates pay nothing.
- **Unbounded maps stay on the JDK fast path.** The guard of §7.3 gains one field read
  (`maxSize != 0`).
- **Rejected writes still run maintenance.** Without a timekeeper and with no other writers, only
  rejected writes run, so they must remove expired entries, or a full map stays full forever.
  `MaxSizeTest` checks this.

**Measured** (16 threads, 32 M unique keys, M inserts/s; HIGHER is better).

| | no limit | limit not reached |
|---|---|---|
| no TTL | 36–47 | 34–38 (off the JDK fast path) |
| TTL | 18–23 | 19–22 |

- A full map drops puts at about 220 M/s: no allocation, no shared writes.
- A TTL cache churning at a 1M limit handles about 95 M puts/s, most of them dropped; expired
  entries free their slots.

**Set views.** `keySet(v).add` and `entrySet().add` return false for a dropped key (an internal
`putVal` variant reports the rejection; until 2026-12-05 they returned true, because `put` returns
null either way). `put`, `putIfAbsent`, `computeIfAbsent` and `merge` still return null for a
dropped key, as documented.

---

## 11. Step 8: `CacheFactory`: many caches, few threads

### 11.1 Registry and schemes

```java
try (var factory = CacheFactory.create(FactoryConfig.builder().name("app").build())) {
    factory.defineScheme("session-*",
        CacheConfig.builder().defaultTtl(Duration.ofMinutes(30)).build());
    Cache<String, Session> web = factory.getCache("session-web");   // gets the scheme's config
}
```

| Decision | Why |
|---|---|
| The factory is an object; `getDefault()` gives a process-wide one | Coherence's convenience, while tests and subsystems can each have an isolated factory and close it |
| The registry is a concurrent map from name to cache, filled with `computeIfAbsent` | creation is race-free, and one name always returns the same instance |
| Schemes: `*` matches any run of characters; the pattern with the most literal characters wins; ties go to the first one defined | Coherence's cache-mapping without XML (D12: programmatic configuration only) |
| `getCache(name, config)` throws if the cache exists with another configuration | it must never silently return a cache with a different TTL than the caller asked for |
| Caches are fully independent: each has its own table, wheel, listeners and statistics | one cache's load, backlog or slow listener never stalls another |
| Threads belong to the factory, never to a cache | a hundred caches must not mean a hundred threads (Ignite runs one TTL worker for all caches; Hazelcast shares its event threads) |

### 11.2 A cache is the map

- **No wrapper.** `CacheImpl extends ObservableConcurrentHashMap implements Cache`. A factory cache
  **is** the map, plus:
  - a name and a configuration;
  - a few factory fields: `cachedClock`, `hooks`, `callerDrainLag`, the budgets, `eventSeed`.

  There is therefore no extra call or object per operation.
- **Not serializable.** Caches belong to their factory; to serialize the contents, copy them into a
  map.

### 11.3 The timekeeper

**Problem.** Without threads, two costs remain:
- **Slow TTL reads.** A standalone map's read of a TTL entry calls `System.nanoTime()`. `getHit`
  then runs at about a quarter of the speed of an untimed read.
- **No idle cleanup.** An idle map never removes anything.

**Decision.** One optional daemon thread per factory, `<factory>-timekeeper`
(`FactoryConfig.TimekeeperMode.THREAD`, the default). It starts on the first TTL write in any of the
factory's caches.

**Cached tick**
- Every `clockInterval` (by default 2²⁵ ns, about 34 ms, a tick / 8), the timekeeper publishes the
  current tick in one shared volatile `int`.
- All caches of a factory share one time origin, so one value serves them all.

**Which clock each path uses**

| Path | Clock | Effect |
|---|---|---|
| reads (`get`, `containsKey`, `getTtl`, traversal snapshots) | the **cached** tick | one volatile read, of a cache line that changes about 30 times a second |
| writes (including `setTtl`), compute, drains | the **real** clock, once per operation | deadlines always come from real time |

- **Never early.** The cached tick is computed from real time, so it is never ahead of it. A stalled
  timekeeper can make an entry stay visible longer, but can never make it expire early.
- **Why writes keep the real clock.** Using the cached tick for writes would need a safety margin,
  and a long enough stall would break any margin.
- **Visibility stays monotonic.** The real clock runs ahead of the cached tick. So when a write
  finds an entry expired, it must **remove** it under the bin lock it holds. Otherwise a following
  read, still on the older cached tick, would see the entry again. Every write already did this
  except `setTtl`, which used to leave it for the drain; `getTtl` used to decide with the real
  clock. Both made an entry reappear after it was reported gone. The randomized stress test found
  this on 16 CPUs, where the cached tick lags more; both were fixed on 2026-11-30.

**Cleanup**
- At each tick boundary, and while some cache still has work left, the timekeeper runs one budgeted
  drain per shard of each cache, round-robin.
- It loops without parking while work is left.

**Callers as a fallback**
- A writer of a factory cache drains only if the timekeeper is at least 2 ticks behind
  (`callerFallback`, on by default; when it is off, callers never drain).
- In normal operation **no caller pays for cleanup**.
- Writers still take shared expiry batches (§9.3) when there are any.

**Work list by identity**
- The timekeeper's list of caches compares caches by identity.
- Maps are equal when their contents are, so a list that used `equals` could skip one of two empty
  caches, or remove the wrong one when a cache is destroyed. A review found this defect on
  2026-11-29.
- The list refuses destroyed caches.
  - A stale reference to a destroyed cache still works as a detached map. Without the refusal, its
    first TTL write would put it back on the list until `close()`.
  - `destroy` marks the cache destroyed **before** it removes the cache, and both the removal and
    `addTimed` (which checks the mark) hold the list's monitor. So a destroy that races with the
    cache's first TTL write always ends with the cache off the list.

**Modes**
- `THREAD`: the default.
- `MANUAL`: no thread; `runTimekeeper()` performs one pass. Used by tests.
- `OFF`: caches behave like standalone maps.

**Why**
- **The largest single gain in the design.** With the cached tick, factory caches read TTL entries
  as fast as untimed entries: about 4× a standalone map and 4–7× Caffeine (§15).
- **R5 still holds for standalone maps.** The thread is explicit (it belongs to an `AutoCloseable`
  factory), shared by all caches, and optional.
- **Precedents:** Ignite's single `ttl-cleanup-worker`, Valkey's cached `mstime`, and Coherence's
  optional `setOptimizeGetTime`.

**Rejected: a cached clock without a thread** (Coherence's `setOptimizeGetTime`). Every operation
that reads the real clock would publish it for readers. But in a read-only period nobody refreshes
it, so expired entries could stay visible indefinitely.

### 11.4 Lifecycle

| Call | Effect |
|---|---|
| `destroyCache(name)` | clears the cache without per-entry events, waits up to 5 s for its queued mode-D events, calls `cacheDestroyed` once per listener and drops the listeners. A later `getCache` creates a new cache |
| `destroyCacheNow(name)` | the same, except that queued events are discarded and `cacheDestroyed` is called at once |
| `close()` | stops the timekeeper, waits once (up to 5 s) for the queued events of all caches, destroys every cache and stops the dispatchers. Idempotent |

**Why no per-entry events on destroy:** tearing down a large cache should not produce millions of
events that nobody needs.

---

## 12. Step 9: Interfaces as the API

```
java.util.concurrent.ConcurrentMap<K,V>     the map (all of §1)
  └─ ObservableMap<K,V>                     + listener registration, setClearEvents          (§10)
       └─ ExpiringMap<K,V>                  + TTL writes, getTtl, setTtl, defaultTtl,         (§7, §9)
            │                                 expireNow, nextExpiryDelay, expiryStats,
            │                                 mappingCount, EXPIRY_NEVER, KEEP_TTL
            ├─ Cache<K,V>                   + name, factory, config, isDestroyed, stats       (§11)
            │     implemented by CacheImpl (package-private; obtained from a CacheFactory)
            └─ implemented by ObservableConcurrentHashMap (the public class)
```

**Decisions**
- **Callers hold interfaces.** Callers need the class only for two things:
  - to construct a standalone map;
  - for the JDK-specific bulk operations (`forEach`/`search`/`reduce` with a parallelism threshold,
    `keySet(V)`), which no interface declares.
- **`ExpiringMap` extends `ObservableMap`.** Every expiry is reported as an event, and the one
  implementation provides both, so a single chain spares user code intersection types.
- **Listeners see `ObservableMap`** (`MapEvent.getSource()`, `entriesCleared`, `cacheDestroyed`), so
  listener code never depends on the implementation class.
- **Constants.** `EXPIRY_NEVER` and `KEEP_TTL` live on `ExpiringMap`.
  `ObservableConcurrentHashMap.EXPIRY_NEVER` still compiles, because a class inherits its
  interfaces' constants.
- **No measurable cost.** Calls through the interfaces are monomorphic in practice: `Ttl.getHit` did
  not change when the benchmark adapter switched to the interface.

---

## 13. Step 10: Serialization, equality and size

| Edge | Decision | Why |
|---|---|---|
| Serialized form | live entries only, each followed by its **remaining** TTL in nanoseconds (−1 = never), plus the default TTL as a stream field; listeners and settings are not written | ticks and origins mean nothing in another JVM, and listeners are code, not data |
| Deserializing | a new origin and the system ticker; deadlines recomputed from the remaining TTLs | the restored map behaves as if each entry had just been written with its remaining TTL |
| Compatibility | the streams are not interchangeable with `java.util.concurrent.ConcurrentHashMap` streams | it is a different class, with a TTL per entry; the segment fields are kept only as CHM keeps them |
| Caches | not serializable (`writeReplace` throws) | they belong to a factory |
| `equals`, `hashCode` | computed over live entries only | an expired entry is absent for every observer |
| `size`, `isEmpty`, `mappingCount` | run due maintenance first; may still count expired entries | counting live entries exactly would need a scan |

---

# Part IV. The result

## 14. Architecture at a glance

### 14.1 Components

```
application threads: get / put / compute / remove / iterate
        |
        v
+-- ObservableConcurrentHashMap (one per standalone map or cache) ---------------------------+
|  table of bins (JDK CHM)   Node = hash key val next; TimedNode adds deadline nextExpiry     |
|    reads:  lock-free lookup, then "hide if expired"                                         |
|    writes: bin lock; expired = absent; one WriteOp (tick, deadline, up to 2 events)         |
|                                                                                             |
|  ExpiryIndex (first TTL write): shards, each one wheel like this:                           |
|    intake stripes --transfer--> slots[4096] + overdue --walk--> due batches --expireKey-->  |
|    (writers, one CAS)           (drainer only)                  (any thread)  (by key,      |
|                                                                               bin lock)     |
|    per shard: one gated drainer; budgets; compaction; back-pressure                         |
|                                                                                             |
|  ListenerSupport (copy-on-write): mode A under the lock, mode B after it, mode D to lanes   |
+---------------------------------------------------------------------------------------------+
        ^ cached tick, drains                               ^ ASYNC events
+-- CacheFactory (optional) --------------------------------+-------------------------------+
|  registry of named caches, schemes | timekeeper thread | dispatcher threads (lanes)        |
+---------------------------------------------------------------------------------------------+
```

| Type | Role |
|---|---|
| `ObservableConcurrentHashMap` | the map: JDK CHM plus expiry and events, in one file kept close to the JDK source |
| `ConcurrentMap` ← `ObservableMap` ← `ExpiringMap` ← `Cache` | the API (§12) |
| `MapListener`, `MapEvent`, `Delivery`, `ClearEvents` | events (§10) |
| `ListenerSupport` | registration snapshot, mode-B delivery and flattening |
| `EventDispatcher` | mode-D lanes and threads |
| `CacheFactory`, `FactoryConfig`, `CacheConfig`, `CacheImpl`, `CacheHooks`, `TickClock` | factory, configuration, timekeeper |
| `Ticker`, `ExpiryStats`, `CacheStats` | time source, counters |

### 14.2 The life of one entry

A call to `cache.put("k", v, Duration.ofMinutes(5))` on a factory cache with a mode-B listener goes
through these stages:

1. **Begin** (`beginTimedWrite`). One clock read gives `nowTick` and the deadline tick.
   - If this is the map's first TTL write, it creates the wheel.
   - The factory then adds the cache to the timekeeper's list, and starts the timekeeper if it is
     not running yet.
2. **Write.** The bin is empty, so the new node, with its deadline already set, is CASed in. The
   `WriteOp` records INSERTED.
3. **After the lock** (`afterTimedWrite`):
   - the listener receives `entryInserted`;
   - the node is filed onto this thread's intake stripe (one CAS);
   - the back-pressure and maintenance gates are checked. There is nothing to do, because the
     timekeeper keeps up.
4. **Reads during the next five minutes:** lookup, `val`, `deadline`, then a comparison with the
   cached tick. The entry is live.
5. **A timekeeper drain** moves the node from the stripe to slot `deadline & 4095`.
6. **The deadline passes.** From the first tick boundary at or after it (plus up to 34 ms for the
   cached tick), every read returns `null`.
7. **The next timekeeper drain** walks that slot, finds the node due and hands it off in a batch.
   `expireKey` then:
   - looks up `"k"`, locks its bin and re-checks the deadline;
   - unlinks the node and decrements the count;
   - delivers `entryDeleted`, with `isExpired()` true, to the listener on the timekeeper thread,
     after the lock.

If instead someone writes `"k"` after the deadline but before the drain, the write reuses the node
under the bin lock and reports DELETED(EXPIRED), then INSERTED. The later drain finds the key live
with a new deadline and re-files it.

### 14.3 Threads

| Thread | Exists when | Does |
|---|---|---|
| application threads | always | all reads and writes; mode A and B listeners; all maintenance on standalone maps; shared expiry batches; fallback drains |
| `<factory>-timekeeper` | a factory in `THREAD` mode, after the first TTL write in any of its caches | publishes the cached tick; drains every timed cache each tick; runs the mode-B listeners of the expiry events it causes |
| `<factory>-events-<i>` | a factory, after the first `ASYNC` registration | delivers mode-D events |
| none | a standalone map | — |

---

## 15. What it costs and what it gains

Selected results; the full tables are in `docs/bench-results/` and `design-history.md` §10.
- **Environments:** "VM" is the 2026-11-26 long run (4 vCPUs); "physical" is the 2026-11-28 run on an
  i7-3770 (4 cores, 8 hardware threads).
- **Setup:** JDK 25.0.5, Caffeine 3.3.1, Coherence CE 26.1, 2 GB heap.

**Cost while TTLs and listeners are unused.** The standard suite against
`java.util.concurrent.ConcurrentHashMap`. *Δ > 0 means ours is faster; ~ means within the 99.9 %
error.*

| Workload | VM | Physical |
|---|---|---|
| mixed reads and writes, put/remove, compute/merge | −7 … +7 %, mostly ~ | −7 … +2 %, mostly ~ |
| single-threaded `getHit`, `containsKey` | −3 … −9 % | −3 … −12 % |
| iteration, 1 K entries | −3 … +15 % | 0 … +1.5 % |
| `reduceValuesSequential`, 1 K entries | −8 % | −3.6 % |
| iteration, 1 M entries | −5 … −13 % | −9 … −13 % |
| `putIfAbsent` hits, 1 K keys, concurrent | +83 % | +84 % |

The remaining cost comes from two places:
- the 8-byte larger node: iteration over 1 M entries, and the allocation per insert;
- the expiry check on reads: single-threaded reads.

**TTL reads and writes.** Physical machine, 4 threads unless noted; the write rows come from the
rerun after the stress-test fixes. *ops/µs, HIGHER is better.*

| Benchmark | standalone map | factory cache | Caffeine | Coherence |
|---|---|---|---|---|
| `getHit`, default TTL | 87.7 | **362.4** | 77.5 | 29.9 |
| `getHit`, per-entry TTL | 87.9 | **361.8** | 50.3 | 30.3 |
| 90 % reads, 10 % writes, per-entry TTL | 85.0 | **189.8** | 44.4 | 14.7 |
| `putUpdate`, per-entry TTL | **46.3** | 45.0 | 27.6 | 1.6 (first run) |
| `putRemove`, per-entry TTL, 1 thread | 7.08 | **7.18** | 3.67 | 2.6 (first run) |

**Expiry under churn.** 4 writers, 1 s TTL, unthrottled; *million inserts/s, HIGHER is better.*

| | ours | Caffeine | Coherence |
|---|---|---|---|
| VM | 8.3–9.6 | 2.9–4.2 | 1.8–2.2 |
| Physical | 7.1–8.5 | 2.5–3.5 | 1.0–1.1 |

When writes stop, only the factory cache empties itself.

**Memory per entry.** 1 M entries, keys and values not counted; *bytes, LOWER is better.*

| | no TTL | with TTLs |
|---|---|---|
| JDK map | 40.4 | — |
| ours | 48.4 | 48.4 |
| Caffeine | 40.4 | 80.4 |
| Coherence | 79.2 | 119.6–122.5 |

**Listeners.** Physical machine, 4 threads; *ops/µs, HIGHER is better.*

| Benchmark | ours | Caffeine | Note |
|---|---|---|---|
| put+remove, same-thread listener | 21.8 (mode B) | 28.2 | we deliver 2 events per put+remove, Caffeine 1 |
| put+remove, asynchronous listener | 9.9 (mode D) | 8.6 | ours keeps per-key order and bounded queues |
| update, asynchronous listener | 20.3 (mode D) | 13.2 | |

**`TimedNode` and the sharded index** (2026-11-30, against master on the same machine).
- **Setup:** 36 GB G1 heap, 16 threads; full tables in
  `docs/bench-results/2026-11-30-timednode-shards/`.
- *Throughput: HIGHER is better; bytes: LOWER is better.*

| | before | after |
|---|---|---|
| no TTL: bytes per entry (100 M, `Integer` key as value) | 83.1 | **67.1** (the JDK map: 67.2) |
| no TTL: loading, M inserts/s | 28.4 | **37.0** (the JDK map: 38.6) |
| TTL: loading, M inserts/s (standalone / factory cache) | 8.9 / 9.7 | **18.1 / 20.9** |
| TTL: put+remove pairs, M/s (standalone / factory cache) | 3.9 / 4.8 | **9.3 / 9.7** |
| TTL: mixed workload, churn, memory per entry | | unchanged |

**Reads, iteration and Caffeine on the branch** (2026-12-01;
`docs/bench-results/2026-12-01-reads-iteration-caffeine/`).
- **Two read regressions, found and fixed.**
  - **Not inlined:** the type check made `liveValue` 48 bytes of bytecode, over HotSpot's 35-byte
    `MaxInlineSize`, so the JIT no longer inlined it at colder call sites. Plain hits and misses
    were 8–10 % slower than on master. The timed part is now a separate method.
  - **Type check at 1M:** with every lookup waiting on cache misses, the extra dependent load of
    `instanceof` made `containsKey` 18 % slower. A map without an expiry index now skips the
    check: no `TimedNode` can exist before the index does.
  - **Final:** plain reads are 3–8 % faster than master. Factory-cache hits on TTL entries are 10 %
    slower at 1K (0.9 ns) and within error at 1M.
- **Against Caffeine (36 GB, 16 threads, TTL):**
  - 2.8–3.5× its loading rate, 1.3–1.4× its mixed throughput and 3× its put+remove rate;
  - 83 against 123 B per entry after loading;
  - in churn at 3 M/s, Caffeine reached 2.7 M/s and kept up to 1.6× the ideal number of entries,
    against 1.01× for ours.
  - Caffeine holds less memory for removed entries: 124 against 151–166 B per live entry at peak.

**Iteration over TTL entries; shared `WriteOp`** (2026-12-05;
`docs/bench-results/2026-12-05-shared-writeop/`).
- **Cause found:** iteration over a freshly filled TTL map was slow because a garbage `WriteOp` sat
  between consecutive nodes, not because of the per-entry check. Switching the check off saved
  about 10 %; a full GC after filling (which compacts the garbage away) removed most of the gap.
- **After the fix (§7.3), ns per entry, LOWER is better (1M sequential keys):** `forEach` 20.5 →
  14.4, `values` 21.6 → 14.9, `reduceValues` 23.5 → 16.3 (the JDK map: 11.5, 11.9, 15.3). After a
  full GC, and with scrambled keys, before and after are equal.
- **What remains:** 1.07–1.26× the JDK map at 1M (the 8-byte larger `TimedNode` and the check);
  `reduceValuesSequential` at 1K is 1.5× (the check, in the bulk-task loop).
- **TTL writes:** updates with the default TTL +13–14 % (1 and 4 threads); per-entry TTLs and
  put+remove unchanged.
- **Benchmark options:** `-Dbench.keys=scrambled` and `-Dbench.gcAfterSetup=true` for
  `IterationBenchmark`. Sequential keys make every map's traversal an ideal sequential sweep, so they
  exaggerate layout effects; with scrambled keys every map misses the cache on each entry.


---

## 16. How it is verified

| Suite | Tests | What it checks |
|---|---|---|
| `ExpiryTest` | 36 | with a manual ticker: rounding, every TTL argument, every write path on expired entries, views and bulk operations, budgets, re-filing, long TTLs, resizes and tree bins, serialization, drains inside a compute, the untimed→timed race, shared expiry, compaction (also after most entries were removed following a sweep), reads inside compute functions and `nextExpiryDelay` inside one never deadlocking, writes in one tick with different TTLs keeping their own deadlines (shared `WriteOp`) |
| `EventTest` | 20 | what each operation reports; lite and per-key registrations; flattening; a multi-threaded mode-A replay against a model; listener `Error`s on writes, expiry drains and `clear()` leaving the map consistent |
| `FactoryTest` | 23 | registry, schemes, conflicts, destroy and close, one thread for many caches, cached tick against the real clock, fallback, `MANUAL` and `OFF`, timely expiry by the real thread, identity in the timekeeper's work list, destroyed caches kept off it (also while a destroy races the first TTL write), an entry reported gone by `setTtl`/`getTtl` staying gone for reads on the cached tick |
| `AsyncEventTest` | 15 | mode D: queue order with wrap-around, rejection and `rejectItem`, per-key order across modes A, B and D, destroy and flush, thread lifecycle, a multi-threaded replay |
| `ClassLoaderReleaseTest` | 1 | a long-lived thread that delivered a `SYNC_AFTER_LOCK` event does not keep an undeployed application's class loader reachable |
| `TimedNodeTest` | 8 | plain and timed node classes; an under-lock listener reading the new value while a plain head becomes timed; a plain entry replaced by a `TimedNode` at the head, middle and tail of its chain by every write that can add a TTL (value, neighbours, events, expiry); readers and iterators while nodes are replaced (never missing or doubling a key); resize and tree bins keeping the classes apart; serialization; per-key event order under contention while heads are replaced |
| `MaxSizeTest` | 16 | maximum size: `keySet(v).add` and `entrySet().add` returning false for a dropped key; every inserting operation dropped when full, updates and removals not; `computeIfAbsent` not calling its function; expired entries never blocking their key and freeing slots; rejected writes still running maintenance; chain and tree bins; `rejectItem` in every mode on the writer, key listeners, lite; listener writes and failures in `rejectItem`; 16 writers, each insert inserted or rejected exactly once; a TTL cache full under real time; the sampled size seeded by `setMaxSize` and deserialization; serialization |
| `ShardTest` | 6 | 8 writers on 4 shards, every entry expiring exactly once; a shard whose writers stopped still drained; a busy own shard not starving an abandoned one; `expireNow` from listeners inside drains never waiting; drains of two maps calling each other never deadlocking; `nextExpiryDelay` the earliest over all shards |
| `DifferentialTest` | 3 | 300 K random operations against the JDK map, without TTLs, with a long default TTL, and with mixed never-expiring entries; the results must be identical |
| `ochm-tests-stress` | 12 | `StressTest`: per-thread model checking of 13 operations with random TTLs, with and without a timekeeper, with 8 expiry shards, and with colliding keys in tree bins; event shadows in every delivery mode must equal the map; `clear()` races; the index and the intake stay bounded under full-speed put+remove. `ExtendedStressTest`: the maximum size (exact entry peak, each rejection reported once in every mode); listener `Error`s in every mode; listeners and compute functions calling back into two caches (deadlock check, with thread dumps on a hang); a steady live heap under long churn with caches created and destroyed; serialization and iteration racing writers; caches destroyed while written |
| `ochm-samples` | 19 | six real uses: sessions, rate limiting, deduplication, read-through, a secondary index, a change feed |

**Mutation checks.** Key fixes were undone one at a time to confirm that their test fails:
- the head-change rule (§10.4): failed 4 runs out of 5;
- enqueueing under the lock (§10.6): failed 3 out of 3;
- compaction and its stand-ins (§9.4);
- the compaction credit and the back-pressure (§9.4, §9.5): each failed within 1 s;
- the traversal split (§6.2);
- the get-first pre-check ignoring expiry (§7.4);
- identity in the work list (§11.3);
- refusing destroyed caches in the work list (§11.3): both of its tests fail without it;
- read-path maintenance without removal, and `nextExpiryDelay` without waiting (§9.1): both deadlock tests fail on the code before the fix;
- `setTtl` removing, and `getTtl` reading on the cached tick (§11.3): the test fails without it.
- holding a listener `Error` back until the bookkeeping is done (§10.1): all three tests fail without it.
- keeping only JDK types in the per-thread delivery state (§10.5): the class-loader test fails without it.
- replacing a head node without firing the under-lock events first (§5): the event-order test fails 3 runs out of 3;
- plain copies at resize (§5): the resize test fails;
- always draining the writer's own shard first (§9.1): the starvation test fails;
- waiting for a drain from inside a drain (§9.1): two maps' drains deadlock, also with one shard each.
- the per-shard compaction trigger (§9.4): the test of a sweep after mass removal fails without it;
- storing the value in the old head before its under-lock events (§5): the listener reads the old value.

**Long runs.** A stress run of 600 s per test passed with about 20 billion operations (4 CPUs). On 16
CPUs with the sharded index it passed with about 31 billion (2026-11-30). On 2026-12-05 the 12 stress
tests ran 60 s each on 16 CPUs, about 10 billion checked operations, and again 30 s each with 256-slot
event queues (14 M async events rejected and every one reported): no failure, and the live heap
stayed flat over 60 s of churn and 16 k caches created and destroyed.

---

## 17. Decision register

Confirmed on 2026-11-25:

| # | Decision | § |
|---|---|---|
| D1 | a plain write resets the TTL to the default; `KEEP_TTL` keeps it | §7.2 |
| D2 | TTLs as `Duration` only; zero or negative = already expired; named constants | §7.2 |
| D3 | +8 B in every node; `TimedNode` only if needed. **Superseded 2026-11-30:** only entries with a TTL use a `TimedNode` | §5 |
| D4 | our own `MapListener`/`MapEvent`, shaped like Coherence's | §10.1 |
| D5 | events carry values by default; lite per registration | §10.1 |
| D6 | `clear()` events configurable: `NONE` (default), `PER_ENTRY`, `CLEARED` | §10.7 |
| D7 | default delivery: mode B | §10.3 |
| D8 | a full mode-D queue rejects the event, calls `rejectItem`, and counts it | §10.6 |
| D9 | cached tick every ~34 ms; caller fallback on | §11.3 |
| D10 | a single-level wheel of 4096 slots | §8.2 |
| D11 | a fixed tick of 2²⁸ ns | §4 |
| D12 | programmatic configuration only | §11.1 |
| D13 | monitoring through `stats()`; JMX later | §9.6 |
| D14 | non-goals: access expiry, size eviction, read events, before-change events | §3.4 |
| D15 | development on a separate branch | — |

Made later, from measurements or tests:

| Decision | § |
|---|---|
| a plain `deadline` field, ordered through `val` | §5 |
| unmodified JDK code while TTLs and listeners are unused | §7.3 |
| two traversal loops | §6.2 |
| `get` first in `putIfAbsent` and `computeIfAbsent` | §7.4 |
| shared expiry, in batches of 64 | §9.3 |
| index compaction, with a credit | §9.4 |
| intake back-pressure | §9.5 |
| one timekeeper and one set of dispatchers per factory; the work list held by identity | §11.3, §10.6 |
| the interface chain as the API | §12 |
| reads never remove entries or wait for a drain | §9.1 |
| a write that finds an entry expired removes it; `getTtl` uses the read clock | §11.3 |
| a listener `Error` is rethrown only after the operation is complete | §10.1 |
| per-thread delivery state holds only JDK types | §10.5 |
| `TimedNode` only for entries with a TTL; plain entries are JDK-sized | §5 |
| the expiry index in shards (one per 4 CPUs by default; `CacheConfig.expiryShards`), each drained by its own writers | §8.2, §9.1 |
| a thread inside a drain never waits for another drain | §9.1 |
| a maximum size that rejects (silently, `rejectItem` with `MAP_FULL`) instead of evicting; approximate; the size summed only near the limit | §10.9 |
| timed writes without listeners share an immutable `WriteOp` per thread stripe (no garbage between nodes) | §7.3 |

---

## 18. Left out, and possible next steps

| Item | Status |
|---|---|
| Hierarchical wheel | would cut re-files for very long TTLs; re-files have not dominated drain cost so far |
| `ExpiryPolicy` | per-entry TTLs for `compute` and `merge`, on create and on update; today they use the default TTL |
| Filter registrations | listeners for a predicate over events |
| Mode C | asynchronous delivery on a user-supplied `Executor` instead of factory threads |
| `ExpiryScheduler` / pacer for standalone maps | `nextExpiryDelay()` with `expireNow()` covers it by hand; the timekeeper covers factory caches |
| `entriesExpired(List)` | one batched callback per drain |
| Dropping expired nodes during a resize | free cleanup inside `transfer` |
| Per-cache key and value type checks, JMX, configuration files | conveniences |
| Measurements not yet made | the cached tick against `nanoTime` in isolation; the crossover between modes B and D (estimated at ~1 µs) |

Measured gaps that remain:
- single-threaded plain hits are 0–7 % slower than the JDK map (2026-12-01). Hits on TTL entries in
  factory caches are 10 % slower than on master at 1K (0.9 ns: the `instanceof TimedNode` check);
- a hit on a TTL entry of a **standalone** map reads the clock (22 ns on the test VM, against a 7 ns
  lookup); factory caches read the cached tick instead;
- iteration over 1 M plain entries is 1–7 % slower; over TTL entries 7–26 % slower (the larger
  node and the per-entry check), and `reduceValuesSequential` at 1K is 1.25–1.5× slower
  (2026-12-05). **Accepted:** at 1K the whole gap is the per-entry expiry check (with the check
  switched off the TTL map matches the plain map), about 2 ns per entry: `instanceof TimedNode`,
  the `deadline` load and a compare in a loop that otherwise costs about 10 ns per entry. It is the
  price of hiding expired entries that are not yet removed (R2). An exact class test saves only
  about 0.5 ns; skipping the check while no deadline can be due would need a safely raised lower
  bound on all deadlines, which was judged not worth its race proofs;
- TTL writes are about half as fast as plain writes on 16 threads (clock read, larger node, the
  drains). Writes with per-entry TTLs that differ per write, or with listeners, still allocate a
  `WriteOp`;
- memory held for removed TTL entries: up to about 1.8× the live entries (§9.4);
- under CPU saturation, mode D rejects events, because its queues are bounded by design;
- mode-B put+remove runs at 0.8× Caffeine, because we deliver two events where it delivers one.

---

## 19. Precedents: what came from where

| From | Ideas taken | § |
|---|---|---|
| Coherence `LocalCache` | ~256 ms buckets; an expiry is a synthetic delete; maintenance triggered by operations and gated | §4, §10.1, §9.1 |
| Valkey 9.2 | reads hide without deleting; one time snapshot per operation; an already-past TTL deletes with an expiry event; no nested notifications | §6, §4, §7.2, §10.5 |
| Hazelcast 5.7 | `int` timestamps that saturate; publish only if someone listens; per-key ordered event threads; maintenance only after the first TTL | §4, §10.8, §10.6, §8.2 |
| Ignite 2.18 | re-check under the entry lock before removing; one cleanup worker for all caches; budgets of about 1000 per pass | §8.5, §11.3, §9.2 |
| Caffeine 3.3 | a single-owner wheel fed by a lock-free buffer; re-filing entries not yet due; a drain status; writer back-pressure; `get` first in `putIfAbsent` | §8.2, §8.4, §9.1, §9.5, §7.4 |
| Netty 4.2 `HashedWheelTimer` | an MPSC hand-off to a single-owner wheel | §8.2 |

What we chose **not** to copy, and why:
- **sorted indexes (Ignite):** O(log n) and an allocation on every update (§8.1);
- **side tables (Hazelcast):** a second lookup and 64 B per entry (§5);
- **a cache-wide lock (Coherence):** loses P2 (§2.9);
- **deleting on read (Hazelcast, the Valkey primary):** loses P1 (§6).

The detailed source-reading notes are in `design-history.md` §2.
