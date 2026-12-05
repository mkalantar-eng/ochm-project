# OCHM developer manual

This manual is for developers who **use** OCHM. It covers the API, worked examples, best practices
for running many fast in-process caches, and the pitfalls to avoid. How OCHM works inside, and why,
is in [`architecture.md`](architecture.md). Section references like "architecture §9" point there.

**OCHM in one paragraph.** `ObservableConcurrentHashMap` is the JDK 25 `ConcurrentHashMap` with
two additions:
- entries can **expire** (a time-to-live per map and per entry);
- **listeners** are told about inserts, updates, removals and expiries.

Reads stay lock-free and writes lock one bin, as in the JDK map. A `CacheFactory` manages many named
caches and owns the few threads they share: one timekeeper thread, and a small pool of event
threads.

**Contents**
1. [Getting started](#1-getting-started)
2. [The API at a glance](#2-the-api-at-a-glance)
3. [Expiry](#3-expiry)
4. [Events](#4-events)
5. [CacheFactory and named caches](#5-cachefactory-and-named-caches)
6. [Recipes](#6-recipes)
7. [Best practices for many fast, scalable caches](#7-best-practices-for-many-fast-scalable-caches)
8. [Pitfalls](#8-pitfalls)
9. [Quick reference](#9-quick-reference)

---

## 1. Getting started

### 1.1 Requirements

- **JDK 25.**
- The library is the `ochm` module of this project, with Maven coordinates
  `org.ochm:ochm:1.0-SNAPSHOT`. It has no runtime dependencies.
- It is not published to a repository yet. Build and install it locally with
  `mvn -pl ochm -am install -DskipTests`.

### 1.2 JVM flags (required)

OCHM is a fork of a JDK class and uses the same JDK internals, so **every JVM that loads it** needs
these flags:

```
--add-exports java.base/jdk.internal.misc=ALL-UNNAMED
--add-exports java.base/jdk.internal.util=ALL-UNNAMED
--add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED
--add-exports java.base/jdk.internal.access=ALL-UNNAMED
```

Without them, the first use fails with:
```
java.lang.IllegalAccessError: class org.ochm.ObservableConcurrentHashMap (in unnamed module ...)
cannot access class jdk.internal.access.SharedSecrets (in module java.base) because module
java.base does not export jdk.internal.access to unnamed module ...
```

Where to put the flags:

| Runs in | Put the flags in |
|---|---|
| Maven tests | `maven-surefire-plugin` `<argLine>` (this project's root `pom.xml` defines them as `${jdk.internal.exports}`) |
| Gradle | `tasks.withType<Test> { jvmArgs(...) }` and `application { applicationDefaultJvmArgs = listOf(...) }` |
| `java -jar app.jar` | the launch command, or the JAR manifest: `Add-Exports: java.base/jdk.internal.misc java.base/jdk.internal.util java.base/jdk.internal.vm.annotation java.base/jdk.internal.access` |
| Containers and scripts | the `java` command line, or the `JDK_JAVA_OPTIONS` environment variable |
| IDE | the run configuration's VM options (for tests too) |

### 1.3 A first map and a first cache

```java
import org.ochm.*;
import java.time.Duration;

// A standalone map whose entries live 30 minutes after their last write. It starts no threads.
ExpiringMap<String, Session> sessions =
    new ObservableConcurrentHashMap<>(10_000, Duration.ofMinutes(30));
sessions.put(id, session);                              // default TTL
sessions.put(tmpId, session, Duration.ofMinutes(5));    // this entry only

// Named caches from a factory, sharing one timekeeper thread and the event threads.
try (var factory = CacheFactory.create()) {
    Cache<String, Order> orders = factory.getCache("orders",
        CacheConfig.<String, Order>builder().defaultTtl(Duration.ofHours(1)).build());
    orders.put(order.id(), order);
}
```

---

## 2. The API at a glance

### 2.1 The types

```
java.util.concurrent.ConcurrentMap<K,V>     everything a ConcurrentHashMap does
  └─ ObservableMap<K,V>                     + addMapListener, addKeyListener, remove...Listener,
       │                                      setClearEvents / getClearEvents
       └─ ExpiringMap<K,V>                  + put/putIfAbsent/replace with a TTL, getTtl, setTtl,
            │                                 defaultTtl, mappingCount, expireNow, nextExpiryDelay,
            │                                 expiryStats; constants EXPIRY_NEVER, KEEP_TTL
            ├─ Cache<K,V>                   + name, factory, config, isDestroyed, stats
            └─ ObservableConcurrentHashMap  the class; also the JDK's parallel bulk operations
```

| Type | What it is |
|---|---|
| `ObservableConcurrentHashMap<K,V>` | the class: constructors, plus `forEach`/`search`/`reduce` with a parallelism threshold and `keySet(V)` |
| `CacheFactory` | creates and manages named caches and their threads; `AutoCloseable` |
| `CacheConfig<K,V>` | an immutable cache configuration, with a builder (§5.2) |
| `FactoryConfig` | an immutable factory configuration, with a builder (§5.1) |
| `MapListener<K,V>` | the callbacks; every method has an empty default |
| `MapEvent<K,V>` | one change: id, key, old and new value, cause |
| `Delivery` | where a listener runs: `SYNC_AFTER_LOCK`, `SYNC_UNDER_LOCK`, `ASYNC` |
| `ClearEvents` | what `clear()` reports: `NONE`, `PER_ENTRY`, `CLEARED` |
| `Ticker` | the time source (`System.nanoTime()` by default; tests pass their own) |
| `CacheStats`, `ExpiryStats` | statistics snapshots (records) |

**Declare variables as interfaces** (`Cache`, `ExpiringMap`, `ObservableMap` or `ConcurrentMap`).
Name the class only to construct a standalone map, or to call the JDK's parallel bulk operations.

### 2.2 Standalone map or factory cache?

| | Standalone `ObservableConcurrentHashMap` | `Cache` from a `CacheFactory` |
|---|---|---|
| Threads | none | one timekeeper per factory; event threads for `ASYNC` listeners |
| Reading a TTL entry | one `System.nanoTime()` call (about 88 ops/µs on 4 threads) | one volatile read of a cached tick (about **360 ops/µs**, higher is better) |
| Removing expired entries | by writers, about once per tick (268 ms); never while the map is idle, unless you call `expireNow()` | by the timekeeper, within about a tick, even when idle |
| `ASYNC` listeners | not available (`IllegalStateException`) | available |
| Names, schemes, statistics | — | yes |
| Serializable | yes (live entries with their remaining TTLs) | no |
| Good for | a few maps inside one component; libraries that must not start threads | an application's caches |

Rule of thumb: **use a factory for application caches**, and especially for read-heavy caches with
TTLs. Use a standalone map when you need one map and no threads.

### 2.3 OCHM, Caffeine or the JDK map?

Measured on 16 vCPUs with a 36 GB G1 heap and 16 threads
(`docs/bench-results/2026-12-01-reads-iteration-caffeine/`). *Throughput: HIGHER is better.
Bytes and pauses: LOWER is better.*

| With a default TTL on every entry | OCHM (factory cache) | Caffeine 3.3.1 (`expireAfterWrite`) |
|---|---|---|
| loading 100 M entries, M inserts/s | 19–22 | 6.2 |
| mixed 90 % reads / 8 % writes / 2 % removes, M ops/s | 17.0 | 11.9 |
| put+remove pairs, M/s | 9.6 | 3.0 |
| bytes per entry after loading | 83 | 123 |
| peak heap per live entry under put+remove churn | 151–166 | **124** |
| churn at 3 M writes/s with a 30 s TTL: achieved, M/s | 3.0 | 2.7 |
| p99 GC pause in that churn, ms | 219 | 354 |

**Without TTLs** OCHM is as fast as the JDK map (24.2 against 22.6 M ops/s mixed) and uses the same
67 B per entry. Single-threaded hits are 0–7 % slower than the JDK map.

| Choose | When |
|---|---|
| **OCHM** | per-entry TTLs, change events, many caches in one JVM, heavy writes |
| **Caffeine** | a maximum size with LRU/LFU eviction (OCHM's maximum size rejects instead, §3.6); remove-heavy caches where memory held for removed entries matters more than throughput; refresh-after-write and other loading features |
| **the JDK map** | no TTLs and no events |

---

## 3. Expiry

### 3.1 Setting TTLs

| Where | How |
|---|---|
| A map's default | `new ObservableConcurrentHashMap<>(capacity, Duration ttl)`, or `CacheConfig.builder().defaultTtl(ttl)`. The default default is `EXPIRY_NEVER` |
| One write | `put(k, v, ttl)`, `putIfAbsent(k, v, ttl)`, `replace(k, v, ttl)`, `replace(k, old, new, ttl)` |
| An existing entry, keeping its value | `setTtl(k, ttl)`: returns false if there is no live entry; fires no event |

TTL values:

| Value | Meaning |
|---|---|
| a positive `Duration` | expire that long after this write |
| `ExpiringMap.EXPIRY_NEVER` | never expire (compared with `equals`; it is `ChronoUnit.FOREVER.getDuration()`) |
| `ExpiringMap.KEEP_TTL` | keep the existing entry's deadline; a new entry gets the default |
| `Duration.ZERO` or negative | **already expired: delete**. Nothing is inserted, and an existing live entry is removed and reported as an expiry (§8.1) |
| longer than ~18 years | saturates to "never" |

A default TTL must be positive or `EXPIRY_NEVER`. Zero, negative and `KEEP_TTL` throw
`IllegalArgumentException`.

### 3.2 What each operation does to the TTL

Expiry is **expire-after-write**: every write without a TTL argument gives the entry the map's
default TTL again, counted from now.

| Operation | TTL afterwards |
|---|---|
| `put(k, v)`, `putAll`, `replace(k, v)`, `replace(k, o, n)`, `compute`, `computeIfPresent`, `merge`, `replaceAll`, `entry.setValue(v)` | **reset to the default** |
| `putIfAbsent(k, v)`, `computeIfAbsent` that inserts | the default, for the new entry |
| `putIfAbsent` / `computeIfAbsent` that finds a live entry | unchanged (nothing was written) |
| any write with `KEEP_TTL` | unchanged; a new entry gets the default |
| `setTtl(k, ttl)` | the new TTL, counted from now; the value is unchanged |
| `get`, `containsKey`, iteration, any read | **unchanged**: reads never extend a TTL (no expire-after-access) |

### 3.3 Reading TTLs

- `getTtl(k)` returns one of:
  - the remaining TTL, rounded **up** to the next tick boundary;
  - `EXPIRY_NEVER`;
  - `null` if there is no live entry.
- `defaultTtl()` returns the map's default.

### 3.4 When an expired entry disappears

There are two moments, and they differ:

1. **It becomes invisible.** This happens at the first tick boundary (ticks are 2²⁸ ns ≈ 268 ms) at
   or after "write time + TTL". It is never early, and at most 268 ms late. From then on, every read
   (`get`, `containsKey`, iteration, bulk operations, `equals`) treats it as absent, and every write
   treats it as absent.
   - On a factory cache, reads use the timekeeper's cached tick. That adds up to one clock interval
     (34 ms by default), or more if the timekeeper is delayed.
2. **It is removed, and the expiry event fires.** This happens later, at whichever comes first:
   - a write to that key;
   - maintenance:
     - **a factory cache:** the timekeeper, about once per tick;
     - **a standalone map:** a writer, about once per tick, while writes happen;
   - `expireNow()`.

Until the entry is removed, `size()`, `isEmpty()` and `mappingCount()` may still count it.

### 3.5 Maintenance hooks (mostly for standalone maps)

| Method | Use |
|---|---|
| `expireNow()` | removes everything due now, on the calling thread; returns the number removed. Never call it from a compute function or a `SYNC_UNDER_LOCK` listener (§8.34) |
| `expireNow(budget)` | the same, visiting at most `budget` index nodes in each expiry shard |
| `nextExpiryDelay(unit)` | how long until something may be due (0 = now, `Long.MAX_VALUE` = nothing indexed); may be early, never late; never waits (returns 0 while maintenance runs) |
| `expiryStats()` | `expiredCount`, `drainRuns`, `drainBudgetExhausted` |

An idle standalone map removes nothing by itself. If you need timely expiry events from it, schedule
`expireNow()`:

```java
var cleaner = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().factory());
cleaner.scheduleWithFixedDelay(map::expireNow, 1, 1, TimeUnit.SECONDS);
```

If you are doing this for several maps, use a `CacheFactory` instead: its timekeeper does the same
job for every cache.

### 3.6 Maximum size: a full map rejects new keys

A map or cache can have a maximum size. When it is full, it **evicts nothing**. It drops writes
that would add a new key and reports them to listeners.

```java
var sessions = new ObservableConcurrentHashMap<String, Session>(16, Duration.ofMinutes(30));
sessions.setMaxSize(100_000);                       // 0 = no limit (the default)

Cache<String, Quote> quotes = factory.getCache("quotes", CacheConfig.<String, Quote>builder()
    .defaultTtl(Duration.ofSeconds(5)).maxSize(1_000_000).build());

quotes.addMapListener(new MapListener<>() {
    @Override public void rejectItem(MapEvent<String, Quote> e) {
        if (e.isMapFull())
            fullDrops.increment();                  // e.getKey(), e.getNewValue(): what was dropped
    }
});
```

- **What a full map drops:** `put`, `putIfAbsent`, `computeIfAbsent`, `compute`, `merge` and
  `putAll` of a key that is not in the map, with or without a TTL.
  - The write stores nothing and returns as if the key had been absent (`put` returns null).
  - `rejectItem` runs for every listener of the key, in every delivery mode, on the writing thread
    and outside the lock. The event's cause is `MAP_FULL`.
  - `rejectedInsertCount()` counts the dropped writes.
- **What always works:** updates of existing keys, removals, and writes over an expired entry of the
  same key.
- **Expired entries free their slots** once removed: within about a tick in factory caches, or at
  the next writes (rejected ones included) or `expireNow()` in standalone maps.
- **`computeIfAbsent`** doesn't call its function when the map is full, so no load is wasted; the
  event then has no value. `compute` has to call its function first.
- **The limit is approximate:** under concurrent inserts the map can go over by a few entries per
  writing thread. Measured: 1–6 over a 20,000 limit with 8 writers.
- **Cost:**
  - Without a TTL, a map with a limit leaves the JDK fast path: inserts run at 34–38 instead of
    36–47 M/s on 16 threads.
  - With a TTL, a limit costs nothing measurable.
  - Dropping a write is cheap: about 220 M rejected puts/s.
- **Changing the limit:** `setMaxSize` works at any time. Lowering it below the current size removes
  nothing. The limit is serialized.

---

## 4. Events

### 4.1 Writing a listener

```java
MapListener<String, Order> audit = new MapListener<>() {
    @Override public void entryInserted(MapEvent<String, Order> e) { log("new", e.getNewValue()); }
    @Override public void entryUpdated (MapEvent<String, Order> e) { log("changed", e.getNewValue()); }
    @Override public void entryDeleted (MapEvent<String, Order> e) {
        log(e.isExpired() ? "expired" : "removed", e.getOldValue());
    }
};
```

| `MapListener` method | Called when |
|---|---|
| `entryInserted(e)` | an entry was added, including over an expired one |
| `entryUpdated(e)` | a live entry's value was replaced |
| `entryDeleted(e)` | an entry was removed explicitly (`e.isExpired()` false) or because it expired (true) |
| `entriesCleared(map)` | `clear()` ran on a map set to `ClearEvents.CLEARED` |
| `rejectItem(e)` | something was **not** done. Cause `MAP_FULL` (`e.isMapFull()`): the map was at its maximum size, so the insert `e` describes was dropped (§3.6). Otherwise: an `ASYNC` event for this listener was not delivered because the queue was full (§4.5) |
| `cacheDestroyed(map)` | the factory destroyed the cache; the listener has been removed |

| `MapEvent` accessor | Value |
|---|---|
| `getId()` | `ENTRY_INSERTED`, `ENTRY_UPDATED` or `ENTRY_DELETED` |
| `getKey()` | the key |
| `getOldValue()`, `getNewValue()` | the values (`null` where there is none, and always `null` for lite registrations) |
| `getCause()`, `isExpired()`, `isSynthetic()` | `EXPLICIT` or `EXPIRED` |
| `getSource()` | the map, as an `ObservableMap` |

### 4.2 Registering

```java
cache.addMapListener(audit);                                   // all entries, the default delivery
cache.addMapListener(audit, true, Delivery.ASYNC);             // lite (no values), on event threads
cache.addKeyListener(watcher, "order-42");                     // one key
cache.addKeyListener(watcher, "order-42", false, Delivery.SYNC_UNDER_LOCK);
cache.removeMapListener(audit);
cache.removeKeyListener(watcher, "order-42");
```

- **Default delivery.** It is `SYNC_AFTER_LOCK`, or the cache configuration's `defaultDelivery`.
- **Registering again in the same scope replaces the options.**
- **All-entries and one-key are separate scopes.** A listener registered in both receives each
  matching event twice.

### 4.3 Choosing a delivery mode

| `Delivery` | Runs | Per-key order | Choose it when |
|---|---|---|---|
| `SYNC_AFTER_LOCK` (default) | on the thread that made the change, right after the bin lock is released | only within one thread's writes | the listener is cheap (a counter, a small in-memory update); it may write to the map |
| `SYNC_UNDER_LOCK` | on the thread that made the change, still holding the bin lock | strict | the listener is very fast, does not touch the map, and must see one key's changes in exact order (a secondary index, §6.5) |
| `ASYNC` (factory caches only) | on one of the factory's event threads | strict, per cache | the listener is slow (I/O, logging, network, a large computation); writers only enqueue |

- **Cheap listeners: `SYNC_AFTER_LOCK`.** Handing an event to another thread costs more than running
  a cheap listener directly. The crossover is estimated at about 1 µs of listener work.
- **Slow listeners: `ASYNC`.**
- **`SYNC_UNDER_LOCK` only for the narrow case above.**

### 4.4 What is reported

| Operation | Events |
|---|---|
| `put` | INSERTED or UPDATED. Over an expired entry: DELETED (expired), then INSERTED |
| `putIfAbsent`, `computeIfAbsent` | INSERTED if they inserted |
| `replace`, `replaceAll`, `compute`, `computeIfPresent`, `merge` | INSERTED, UPDATED or DELETED (explicit), depending on the outcome |
| `remove`, and removal through views and iterators | DELETED (explicit) |
| a write with a zero or negative TTL | DELETED (expired), if a live entry existed |
| expiry | DELETED (expired), **exactly once** per entry, when the entry is removed (§3.4) |
| `setTtl` | nothing, unless it removes the entry |
| `clear()` | `ClearEvents.NONE` (default): nothing. `PER_ENTRY`: one DELETED per entry. `CLEARED`: one `entriesCleared` |
| `destroyCache` | one `cacheDestroyed` per listener; no per-entry events |
| reads | nothing |

### 4.5 Rejected `ASYNC` events

Each event thread has a bounded queue (8192 writes by default). When a listener cannot keep up and
its queue is full:
- the event is **rejected**: the writer never blocks;
- the listener's `rejectItem(event)` runs on the writer's thread;
- `stats().rejectedEvents()` goes up.

A rejected event leaves the listener with a gap for that key. Keep `rejectItem` cheap, and repair
the gap later, for example by marking the key and re-reading it (§6.6).

### 4.6 Which thread runs my listener?

| What caused the event | `SYNC_UNDER_LOCK` | `SYNC_AFTER_LOCK` | `ASYNC` |
|---|---|---|---|
| a caller's write | that caller, holding the bin lock | that caller, after the lock | an event thread |
| an expiry removed by a write to the key | that writer, holding the lock | that writer | an event thread |
| an expiry removed by maintenance on a **standalone** map | whichever thread ran it: a writer (after its own bin lock is released), or a caller of `expireNow()`. Reads and `size()` never remove entries | same | — |
| an expiry removed by a factory cache's **timekeeper** | the timekeeper thread | the timekeeper thread | an event thread |
| an expiry removed in a shared batch (heavy expiry load) | the writer that took the batch, even if it wrote another key | same | an event thread |
| `clear()` with `PER_ENTRY` | the clearing thread | the clearing thread | an event thread |
| `entriesCleared`, `cacheDestroyed` | the calling thread | the calling thread | the calling thread |
| `rejectItem` | — | — | the writer, after the lock |

**Expiry events with synchronous delivery can run on threads you don't expect**, including the
timekeeper, which serves every cache of the factory (§8.13).

---

## 5. `CacheFactory` and named caches

### 5.1 Creating a factory

```java
var factory = CacheFactory.create(FactoryConfig.builder()
    .name("orders-service")                   // thread names: orders-service-timekeeper, -events-0, ...
    .eventThreads(2)
    .build());
```

| `FactoryConfig.Builder` | Default | Notes |
|---|---|---|
| `name(String)` | `"cache-factory"` | used in thread names |
| `ticker(Ticker)` | `Ticker.system()` | shared by all caches of the factory |
| `timekeeper(TimekeeperMode)` | `THREAD` | `THREAD`: one daemon thread, started on the first TTL write in any cache. `MANUAL`: no thread; call `runTimekeeper()` (tests). `OFF`: caches behave like standalone maps |
| `clockInterval(Duration)` | 2²⁵ ns ≈ 34 ms | how often the cached tick is refreshed; between 0 (exclusive) and one tick |
| `callerFallback(boolean)` | `true` | if the timekeeper falls 2 ticks behind, writers clean up themselves |
| `defaultCacheConfig(CacheConfig)` | `CacheConfig.defaults()` | for names that match no scheme |
| `eventThreads(int)` | `min(4, max(1, CPUs/2))` | `ASYNC` delivery threads, shared by every cache; 1–256 |
| `eventQueueCapacity(int)` | 8192 | per event thread, rounded up to a power of two |

Other ways to get a factory:
- `CacheFactory.create()`: a new factory with the defaults.
- `CacheFactory.getDefault()`: a process-wide factory named `"default"`, created on first use (and
  again after it is closed).

### 5.2 Getting caches

```java
CacheConfig<String, Quote> quotes = CacheConfig.<String, Quote>builder()
    .defaultTtl(Duration.ofSeconds(30))
    .initialCapacity(50_000)
    .defaultDelivery(Delivery.ASYNC)
    .build();
Cache<String, Quote> c1 = factory.getCache("quotes", quotes);   // creates it, or checks the config
Cache<String, Quote> c2 = factory.getCache("quotes");           // the same instance
```

| `CacheConfig.Builder` | Default | Notes |
|---|---|---|
| `defaultTtl(Duration)` | `EXPIRY_NEVER` | positive or `EXPIRY_NEVER` |
| `initialCapacity(int)` | 16 | expected entries; presize big caches |
| `clearEvents(ClearEvents)` | `NONE` | what `clear()` reports |
| `defaultDelivery(Delivery)` | `SYNC_AFTER_LOCK` | for `addMapListener(l)` / `addKeyListener(l, k)` |
| `wheelSlots(int)` | 4096 (≈ 18 min per revolution) | a power of two, at least 64 |
| `maxSize(long)` | 0 = none | a full cache drops new keys and calls `rejectItem` (§3.6); nothing is evicted |
| `expiryShards(int)` | 0 = one per 4 CPUs, at most 8 | 1, 2, 4 or 8; more shards let more threads expire in parallel, each costs 16–34 KB |
| `drainNodeBudget(int)` | 1024 | index nodes per maintenance run |
| `drainTimeBudget(Duration)` | 1 ms | time per maintenance run; zero = no limit |

- **`getCache(name, config)`** creates the cache, or returns the existing one. It throws
  `IllegalStateException` if the existing cache has a different configuration (configurations
  compare by value).
- **`getCache(name)`** uses the most specific matching **scheme**, or the factory's default:
  ```java
  factory.defineScheme("session-*", CacheConfig.builder().defaultTtl(Duration.ofMinutes(30)).build());
  factory.defineScheme("session-admin-*", CacheConfig.builder().defaultTtl(Duration.ofMinutes(5)).build());
  factory.getCache("session-web");          // 30 min
  factory.getCache("session-admin-ui");     // 5 min: more literal characters win
  ```
  - `*` matches any run of characters.
  - When two patterns tie, the one defined first wins.
  - `configFor(name)` shows what a new cache would get.
- **`cacheNames()`** lists the current caches.

### 5.3 Lifecycle

| Call | Effect |
|---|---|
| `destroyCache(name)` | clears the cache (no per-entry events), waits up to 5 s for its queued `ASYNC` events, then calls `cacheDestroyed` once per listener and drops the listeners. A later `getCache(name)` creates a **new** cache |
| `destroyCacheNow(name)` | the same, but queued `ASYNC` events are discarded and `cacheDestroyed` is called at once |
| `flushEvents(Duration)` | waits until every `ASYNC` event queued before the call has been delivered; false on timeout |
| `close()` | stops the timekeeper, delivers queued events (up to 5 s), destroys every cache and stops the event threads. Idempotent; a closed factory creates no caches |
| `isClosed()`, `cache.isDestroyed()` | state checks |

### 5.4 Statistics

```java
CacheStats s = cache.stats();
s.name(); s.size(); s.rejectedEvents();
s.expiry().expiredCount(); s.expiry().drainRuns(); s.expiry().drainBudgetExhausted();
```

| Watch | Healthy | If not |
|---|---|---|
| `rejectedEvents` | 0, or rare | an `ASYNC` listener is too slow: speed it up, add `eventThreads`, raise `eventQueueCapacity`, or move it to its own factory |
| `drainBudgetExhausted` | rare spikes | it rises steadily: expiry falls behind. Raise `drainNodeBudget`, or check for a slow listener on expiry events |
| `size` against your expectation | stable | it grows: TTLs too long for the write rate, or no TTL (OCHM has no size limit, §8.27) |

---

## 6. Recipes

Each recipe is a runnable sample in `ochm-samples` (`org.ochm.samples`), with a test and a live demo
(`ochm-samples/run.sh`). The snippets show the essential lines.

### 6.1 Read-through cache with negative caching (`readthrough/ProductCatalog`)

```java
Cache<String, Optional<Product>> cache = factory.getCache("products",
    CacheConfig.<String, Optional<Product>>builder().defaultTtl(ttl).build());

Optional<Product> find(String sku) {
    var loadedHere = new boolean[] {false};
    var p = cache.computeIfAbsent(sku, k -> { loadedHere[0] = true; return repository.findBySku(k); });
    if (loadedHere[0] && p.isEmpty())
        cache.setTtl(sku, negativeTtl);       // "not found" lives shorter
    return p;
}
```
- `computeIfAbsent` loads each key **once**, even when many requests miss it at the same time.
  Hits take no lock.
- The loader runs while holding one bin lock: fine for millisecond loads, wrong for slow ones (§6.7,
  §8.25).
- Cache "not found" too, as `Optional.empty()`, with a shorter TTL. Otherwise clients that probe
  unknown keys reach the database every time.

### 6.2 Sessions with an idle timeout (`sessions/SessionStore`)

```java
Cache<String, Session> sessions = factory.getCache("sessions",
    CacheConfig.<String, Session>builder().defaultTtl(idleTimeout).build());
sessions.addMapListener(new MapListener<>() {
    @Override public void entryDeleted(MapEvent<String, Session> e) {
        onEnd.accept(e.getOldValue(), e.isExpired() ? EndReason.TIMEOUT : EndReason.LOGOUT);
    }
}, false, Delivery.ASYNC);

Optional<Session> touch(String id) {
    var s = sessions.get(id);
    if (s == null || !sessions.setTtl(id, idleTimeout))   // sliding expiry: push the deadline out
        return Optional.empty();
    return Optional.of(s);
}
```
- **Reads don't extend TTLs**, so idle expiry is built by calling `setTtl` on each access.
- `setTtl` returning false means the session ended between the `get` and the `setTtl`.
- The end-of-session hook is `ASYNC`, so slow cleanup never delays a request.

### 6.3 Rate limiter on a standalone map (`ratelimit/FixedWindowRateLimiter`)

```java
ExpiringMap<String, Integer> counters =
    new ObservableConcurrentHashMap<>(1024, window.multipliedBy(2));

boolean tryAcquire(String client) {
    var w = Math.floorDiv(System.nanoTime(), window.toNanos());
    return counters.merge(client + '#' + w, 1, Integer::sum) <= limit;
}
```
- `merge` is atomic and locks only one bin, so clients never contend with each other.
- Old windows expire by themselves, so memory follows the active clients. No cleanup job is needed.
- A standalone map is enough: writers do the maintenance.

### 6.4 Exactly-once message handling (`dedup/IdempotentConsumer`)

```java
if (seen.putIfAbsent(messageId, State.IN_PROGRESS) != null)
    return false;                                         // a duplicate
try {
    handler.accept(message);
} catch (RuntimeException e) {
    seen.remove(messageId, State.IN_PROGRESS);            // let the broker's retry through
    throw e;
}
seen.replace(messageId, State.DONE, ExpiringMap.KEEP_TTL);   // the window counts from the first delivery
```
- `putIfAbsent` is the claim: of two concurrent deliveries, exactly one wins.
- `KEEP_TTL` stops the state change from restarting the deduplication window.

### 6.5 A secondary index kept by a listener (`index/OrderStore`)

```java
orders.addMapListener(new MapListener<>() {
    @Override public void entryInserted(MapEvent<String, Order> e) { link(e.getNewValue()); }
    @Override public void entryUpdated(MapEvent<String, Order> e) {
        if (!e.getOldValue().customer().equals(e.getNewValue().customer())) {
            unlink(e.getOldValue());
            link(e.getNewValue());
        }
    }
    @Override public void entryDeleted(MapEvent<String, Order> e) { unlink(e.getOldValue()); }
}, false, Delivery.SYNC_UNDER_LOCK);
```
- Callers write only the primary cache. Inserts, updates, removals **and expiry** all reach the
  index through events.
- `SYNC_UNDER_LOCK` gives strict per-key order, so the index never applies an insert after the
  delete that followed it.
- The listener must be quick, and it updates a *different* map, never `orders`.

### 6.6 A change feed with back-pressure (`changefeed/PriceFeedPublisher`)

```java
prices.addMapListener(new MapListener<>() {
    @Override public void entryUpdated(MapEvent<String, BigDecimal> e) { sink.priceChanged(e.getKey(), e.getNewValue()); }
    @Override public void entryDeleted(MapEvent<String, BigDecimal> e) { sink.delisted(e.getKey()); }
    @Override public void rejectItem(MapEvent<String, BigDecimal> e)  {           // cheap
        if (!e.isMapFull()) dirty.add(e.getKey());     // MAP_FULL: a dropped insert, not a gap
    }
}, false, Delivery.ASYNC);

int resync() {                                  // call periodically
    for (var symbol : dirty) {
        dirty.remove(symbol);
        var p = prices.get(symbol);
        if (p == null) sink.delisted(symbol);
        else prices.replace(symbol, p, p, ExpiringMap.KEEP_TTL);   // re-publish through the ordered queue
    }
    ...
}
```
- Writers only enqueue, so a slow sink never slows down price updates.
- A rejected event marks the key "dirty". The repair re-injects the current value as an update, so
  it travels through the key's ordered queue and can never overtake a newer change.

### 6.7 Slow loads: cache a future

`computeIfAbsent` holds a bin lock while the loader runs, and other keys in that bin wait. For loads
that take more than a few milliseconds, cache a `CompletableFuture` and load outside the lock:

```java
Cache<String, CompletableFuture<Product>> cache = factory.getCache("products-async", config);

CompletableFuture<Product> find(String sku) {
    var f = cache.computeIfAbsent(sku,
        k -> CompletableFuture.supplyAsync(() -> repository.load(k), loaderPool));   // returns at once
    f.whenComplete((p, ex) -> { if (ex != null) cache.remove(sku, f); });            // don't cache failures
    return f;
}
```
- The removal compares by `equals`, which for a `CompletableFuture` means identity. It therefore
  removes only this failed future, never a newer one.

### 6.8 Testing with a manual clock

**Standalone map:** pass a `Ticker`, advance it, and call `expireNow()`.
```java
var now = new AtomicLong();
ExpiringMap<String, String> m = new ObservableConcurrentHashMap<>(16, Duration.ofSeconds(30), now::get);
m.put("k", "v");
now.addAndGet(Duration.ofSeconds(31).toNanos());
assertEquals(1, m.expireNow());
assertNull(m.get("k"));
```

**Factory:** use `MANUAL` mode and call `runTimekeeper()` after advancing the clock. It publishes
the new tick for reads and drains every cache.
```java
var now = new AtomicLong();
try (var f = CacheFactory.create(FactoryConfig.builder()
        .ticker(now::get).timekeeper(FactoryConfig.TimekeeperMode.MANUAL).build())) {
    Cache<String, String> c = f.getCache("c",
        CacheConfig.<String, String>builder().defaultTtl(Duration.ofSeconds(1)).build());
    c.put("k", "v");
    now.addAndGet(Duration.ofSeconds(2).toNanos());
    f.runTimekeeper();
    assertNull(c.get("k"));
}
```

For `ASYNC` listeners, call `factory.flushEvents(Duration.ofSeconds(5))` before asserting on what
they received.

---

## 7. Best practices for many fast, scalable caches

### 7.1 Structure

- **One factory per application, many caches in it.** Each factory in `THREAD` mode starts its own
  timekeeper, and each starts its own event threads. A hundred caches in one factory still use one
  timekeeper and `eventThreads` event threads.
- **A second factory only for isolation** (§7.3), or in tests: a fresh factory per test, closed
  afterwards.
- **One cache per kind of data.** Each cache has its own table, expiry index, listeners and
  statistics, so a busy or misbehaving cache never slows another one at the map level. Separate
  caches also give separate statistics and independent TTLs.
- **Configure families of caches once** with `defineScheme("tenant-*-sessions", ...)`. Prefer
  `getCache(name, config)` where the code that creates a cache knows its configuration: the factory
  then checks it.
- **Hand caches around as `Cache<K,V>`** (or `ExpiringMap<K,V>`), not as the class.
- **Close the factory on shutdown** (try-with-resources, or your container's shutdown hook), so
  queued `ASYNC` events are delivered.

### 7.2 Make reads fast

- **Use factory caches for read-heavy data with TTLs.** Their reads use the cached tick, about 4×
  faster than a standalone map's `System.nanoTime()` per read.
- **Keep data with and without TTLs in different caches.**
  - Entries without a deadline never read the clock, even in a map that has TTLs.
  - But a map's first TTL write switches it to the timed write and traversal path for good, and an
    untimed cache keeps the plain JDK code paths (§8.30).
- **Keep values immutable.** Readers never lock, so a value mutated in place can be seen half-done,
  and `ASYNC` listeners may see a later state than the one the event was about (§8.15).
- **Keep `size()`, iteration, `toString`, `equals` and `hashCode` off hot paths.** They are O(n),
  or estimates; `size()` also runs due maintenance.

### 7.3 Make writes scale

- **Presize** big caches with `initialCapacity`: resizing copies entries.
- **Avoid hot keys.** Writers of one key, or of keys in one bin, share a lock. For counters, store a
  `LongAdder` and increment it after
  `computeIfAbsent(k, x -> new LongAdder())`, instead of calling `merge` on a hot key.
- **Keep compute functions short.** `compute`, `computeIfAbsent`, `computeIfPresent` and `merge` run
  under the bin lock. Never do I/O in them, and never write to the same map from them (§8.25).
- **Per-entry TTLs cost the same as the default TTL.** Use whichever fits.

### 7.4 Choose TTLs

- **Not much shorter than a second.** Expiry has 268 ms granularity: a 50 ms TTL lives up to about
  268 ms. For sub-second precision, store a timestamp and check it yourself.
- **Add jitter to entries written together.** Entries loaded in one burst (a warm-up, a batch
  import) with the same TTL all expire in the same tick, and the reload storm then hits your
  backend at once. Spread them, for example:
  ```java
  var ttl = base.plusMillis(ThreadLocalRandom.current().nextLong(base.toMillis() / 10));   // +0–10 %
  cache.put(k, v, ttl);
  ```
- **TTLs are your only memory bound** (no size-based eviction). Estimate the entries you will hold
  as write rate × TTL.
- **Idle timeouts:** call `setTtl` on access (§6.2).

### 7.5 Listeners

- **Pick the mode by cost:**
  - cheap: `SYNC_AFTER_LOCK`;
  - slow: `ASYNC`;
  - exact per-key order from a tiny listener that doesn't touch the map: `SYNC_UNDER_LOCK`.
- **Register lite** (`addMapListener(l, true, ...)`) when you need only keys: no value references
  are kept in events.
- **Use per-key listeners for a few keys only.** For many keys, one all-entries listener that
  filters is cheaper.
- **Never block in a synchronous listener.** It runs on the writer's thread, and for expiry events
  sometimes on the timekeeper (§4.6).
- **Implement `rejectItem` for `ASYNC` listeners whose correctness depends on every event**, and
  repair gaps from the current state (§6.6). Watch `rejectedEvents`. Check `e.isMapFull()` first:
  on a map with a maximum size, `rejectItem` also reports dropped inserts, in every mode, and those
  leave no gap.
- **Size the event threads for the slowest `ASYNC` listener.** All caches of a factory share the
  event threads and their queues, so one slow listener delays, and can cause rejections for, the
  listeners of other caches whose keys use the same thread (§8.19).
  - **Fixes:** more `eventThreads`, a bigger `eventQueueCapacity`, or a separate factory for that
    cache.

### 7.6 Memory

- **Per entry:** an entry **without a TTL costs exactly what it costs in the JDK map** (a 32-byte
  node, or 40 bytes above 32 GB). An entry with a TTL uses a larger node: +8 bytes, or +16 bytes
  above 32 GB. Plus your key and value objects in both cases.
- **Per map with TTLs:** the expiry index takes 16–34 KB per shard: 16 KB of wheel slots (default
  4096) plus about 280 bytes per intake stripe.
  - **Shards:** by default one per 4 CPUs, a power of two, at most 8. Each is created only when a
    thread first files into it, so a map written by one thread has one, but a cache written by many
    threads ends up with all of them: up to about 270 KB on a machine with 32 or more CPUs.
  - **Many small TTL caches:** use `CacheConfig.Builder.expiryShards(1)`, and a smaller `wheelSlots`
    (at least 64). Keep the default for large, write-heavy caches: there the shards double TTL
    write throughput or better.
  - Standalone maps always use the default.
- **Expired entries hold memory until they are removed.** In factory caches that is about a tick.
  In standalone maps it waits for the next write or `expireNow()`.
- **Removed entries can stay referenced** by the expiry index until their slot comes due, or until a
  compaction sweep. Compaction keeps this bounded (about twice the live entries at most). It is
  automatic.
- **`-XX:+UseCompactObjectHeaders`** (JDK 25) shrinks OCHM's node from 40 to 32 bytes. Measure it for
  your workload.
- **Heaps above 32 GB** turn compressed oops off, and every reference becomes 8 bytes. An entry with a
  TTL then costs 16 B more than a plain one (56-byte node against 40). Measured at 36 GB, with one
  `Integer` as key and value: 67 B per entry without a TTL (as the JDK map), 83 B with one, and
  123 B for Caffeine with expiry. Stay at or below 32 GB where you
  can (`docs/bench-results/2026-11-30-large-heap-g1/`).
- **Remove-heavy caches with long TTLs** keep removed entries reachable from the expiry index until
  compaction sweeps them. That is up to about the live set again (measured: the live heap
  oscillates between 1× and 1.8×). Size the heap for it, or use shorter TTLs.

### 7.7 Maintenance tuning

The defaults (1024 nodes, 1 ms per run) suit most caches. Two cases call for changes:
- **Standalone maps with strict write latency:** lower `drainTimeBudget` or `drainNodeBudget` (for
  factory caches, set them in `CacheConfig`). Maintenance then runs in smaller pieces.
- **Expiry falling behind** (`drainBudgetExhausted` rising, `size` growing): raise
  `drainNodeBudget`. Check that no slow synchronous listener runs on expiry events.

Leave `callerFallback` on: if the timekeeper is stalled, writers keep the caches clean.

### 7.8 Checklist for a new cache

- [ ] Does it belong in the application's factory (yes, unless it needs isolation)?
- [ ] Name, `defaultTtl` and `initialCapacity` set, or a scheme that covers it?
- [ ] Values immutable?
- [ ] TTLs jittered if many entries are written at once?
- [ ] Listeners: mode chosen by cost; `rejectItem` handled for `ASYNC`?
- [ ] A bound needed? Then `maxSize` set, and dropped writes visible: `rejectItem` (`isMapFull()`) or `rejectedInsertCount()` monitored?
- [ ] Is `clear()` used? Then are `ClearEvents` set, if listeners mirror the cache?
- [ ] `stats()` exported to your monitoring?

---

## 8. Pitfalls

### Expiry

**8.1 `Duration.ZERO` deletes.** `put(k, v, Duration.ZERO)` means "already expired": nothing is
inserted, an existing entry is removed (reported as expired), and the old value is returned. Other
APIs use 0 for "default" or "never"; here use the overload without a TTL for the default, and
`EXPIRY_NEVER` for "never".

**8.2 Every write resets the TTL.** `put`, `replace`, `compute`, `merge`, `putAll`, `replaceAll` and
`entry.setValue` all give the entry the default TTL again. To change a value but keep its deadline,
use `put(k, v, KEEP_TTL)`, `replace(k, v, KEEP_TTL)` or `replace(k, old, new, KEEP_TTL)`. The
compute family has no TTL parameter, so compute, then `setTtl` if needed.

**8.3 Reads don't keep entries alive.** There is no expire-after-access. An entry read every second
still expires when its TTL runs out. For an idle timeout, call `setTtl` on access (§6.2).

**8.4 `size()` counts expired entries.**
- `size()`, `isEmpty()` and `mappingCount()` count expired entries that are not removed yet. They
  are reads, and reads never remove entries (that is what keeps them safe inside a compute
  function). Removal is done by:
  - on factory caches, the timekeeper, within about a tick;
  - on standalone maps, the next write, or `expireNow()`.
- So after a deadline, `isEmpty()` can be false while every `get` returns `null`: briefly on a
  factory cache, and on a standalone map until the next write.
- Don't base logic on them. Iterate (iteration skips expired entries), or test the keys you care
  about.

**8.5 Expiry events come at removal, not at the deadline.**
- **Factory caches:** within about a tick.
- **Standalone maps:** at the next write after the deadline, or at `expireNow()`. An idle
  standalone map never reports expiry on its own.
- If you need "timer" semantics, use a factory cache or schedule `expireNow()` (§3.5).

**8.6 Short TTLs are coarse.** Ticks are 268 ms. A 10 ms TTL makes an entry invisible within the
current tick (anywhere up to 268 ms later). OCHM is not a timer service.

**8.7 Same TTL, same tick, same stampede.** Entries written in one burst with one TTL expire
together. Add jitter (§7.4).

**8.8 Iterators use a snapshot of time.** An iteration decides expiry with the tick from when it
started. An entry that expires during a long iteration can still be returned. Re-check with `get`
if that matters.

**8.9 A custom `Ticker` must be monotonic.** It must return nanoseconds that never go backwards,
from any thread. Never base it on `System.currentTimeMillis()` (wall-clock jumps break expiry). A
factory's ticker is shared by all its caches.

**8.10 Tests in `MANUAL` mode need `runTimekeeper()`.** Reads use the cached tick, so after
advancing the test clock, `get` keeps returning expired entries until `runTimekeeper()` publishes
the new tick. Writes and `expireNow()` read the ticker directly.

### Events

**8.11 Double delivery from two scopes.** A listener registered with both `addMapListener` and
`addKeyListener` receives the key's events twice. Registering again in the *same* scope replaces
the old registration.

**8.12 `SYNC_AFTER_LOCK` doesn't order events across threads.** When two threads write the same key,
their listeners may run in either order. A mirror (index, replica, view) fed this way can end up
wrong. Use `SYNC_UNDER_LOCK` or `ASYNC`: both keep strict per-key order.

**8.13 Synchronous expiry listeners run on surprising threads.**
- With `SYNC_*` delivery, an expiry event runs on whichever thread removes the entry (§4.6). That
  can be:
  - the timekeeper;
  - a request thread doing an unrelated `put` that took a batch of expiry work;
  - a thread calling `expireNow()`.
- A slow synchronous expiry listener therefore slows unrelated writers, and on a factory cache it
  delays cleanup of **every** cache of the factory.
- **Use `ASYNC` for anything slow.**

**8.14 `SYNC_UNDER_LOCK` listeners must not use the map, or block.**
- They run while a bin lock is held. Calling the same map can deadlock or corrupt the operation in
  progress.
- Blocking stalls every write to that bin.
- Writing to another map is fine if it is quick, as in §6.5. Reading this map is safe: reads never
  block. But never call `expireNow()` from such a listener, or from a compute function (§8.34).

**8.15 Events carry references, not copies.** `getOldValue()` and `getNewValue()` are the stored
objects. If values are mutated in place, an `ASYNC` listener may see a later state than the one
the event describes. Keep values immutable.

**8.16 Listener exceptions are swallowed.** A listener's `RuntimeException` is logged
(`System.Logger`), and the write still succeeds. Listeners cannot veto changes. For `Error`s, see
§8.35.

**8.17 Registration races.**
- A write already in progress when a listener registers may not be reported.
- `ASYNC` events queued before `removeMapListener` may still arrive after it returns.
- `entriesCleared` is not ordered with `ASYNC` events still queued.

**8.18 `clear()` and destroy are quiet.** By default `clear()` reports nothing, and
`destroyCache` reports only `cacheDestroyed`. A listener that mirrors the cache must handle those,
or the cache must use `ClearEvents.PER_ENTRY` or `CLEARED`.

**8.19 One slow `ASYNC` listener affects other caches.** The event threads and their bounded
queues belong to the factory. A listener that cannot keep up fills its thread's queue, which delays
the events of every other cache routed to that thread; when the queue is full, their events are
rejected too. Give such a listener its own factory, or more threads and capacity.

**8.20 `ASYNC` needs a factory.** On a standalone map, or after the factory is closed,
`addMapListener(l, lite, Delivery.ASYNC)` throws `IllegalStateException`.

**8.21 Lite events have no values.** `getOldValue()` and `getNewValue()` are always `null` for a
lite registration.

### Factory and caches

**8.22 A factory per cache.** Each `THREAD`-mode factory starts its own timekeeper and its own event
threads. Share one factory.

**8.23 `getCache(name)` does not check types.**
```java
Cache<String, Order> a = factory.getCache("x");
Cache<Long, User>    b = factory.getCache("x");   // compiles, same cache: ClassCastException later
```
Give each cache one typed accessor in your code, or use `getCache(name, typedConfig)` consistently.

**8.24 A destroyed cache still works, detached.**
- After `destroyCache(name)` or `close()`, an old `Cache` reference still reads and writes. But it is:
  - empty;
  - unregistered;
  - without listeners;
  - no longer cleaned up by the factory's timekeeper (with `callerFallback` on, its writers clean
    up instead).
- `getCache(name)` returns a **new** cache.
- Don't keep references across a destroy. Re-fetch from the factory, or check `isDestroyed()`.

**8.25 Long or re-entrant compute functions.** The function of `compute`, `computeIfAbsent`,
`computeIfPresent` or `merge` runs under the bin lock.
- A slow function blocks every other writer of that bin.
- A function that writes to the same map can fail with `IllegalStateException("Recursive update")`
  or deadlock.

This is inherited from `ConcurrentHashMap`. Load slowly outside the lock (§6.7).

**8.26 Schemes apply when a cache is created.** `defineScheme` does not change caches that already
exist, and `getCache(name, config)` ignores schemes.

**8.27 A maximum size rejects; it never evicts.** With `maxSize` set, a full map drops new keys (§3.6).
The entries already in it stay until they expire or you remove them. If you need LRU or LFU
eviction, use a library that provides it (for example Caffeine).

**8.27a A rejected write looks like a successful one to the caller.** `put`, `putIfAbsent`,
`computeIfAbsent` and `merge` return null either way. Check `containsKey`, listen for
`rejectItem`, or watch `rejectedInsertCount()`. (`keySet(v).add` and `entrySet().add` do tell:
they return false for a dropped key.) And `compute` still
runs its function for an absent key before the result is dropped; `computeIfAbsent` does not.

**8.28 The default factory is shared by the whole JVM.** Libraries that all use
`CacheFactory.getDefault()` share cache names, and one `close()` closes it for everyone (the next
`getDefault()` creates a new one). Applications should create their own factory.

### Map semantics

**8.29 Maps compare by content.**
- `equals` and `hashCode` of any map (OCHM, or the JDK map) are computed over its entries: O(n), and
  they change as the content changes.
- So never put caches into a `HashSet`, use them as `HashMap` keys, or call `List.contains` or
  `List.remove` with them: two empty caches are "equal".
- Use identity collections instead: `IdentityHashMap`, or
  `Collections.newSetFromMap(new IdentityHashMap<>())`.
- OCHM's own factory had exactly this bug once (architecture §11.3).

**8.30 A map's first TTL write is permanent.** It creates the expiry index and moves the map to the
timed write and traversal paths for good, even if all TTL entries are later removed. While at least
one listener is registered, the map also leaves the JDK fast path. Both costs are small, but
untimed, unobserved data is fastest in its own map.

**8.31 No nulls.** As in `ConcurrentHashMap`, `null` keys and values throw `NullPointerException`.
`null` always means "absent", including "expired".

**8.32 Serialization.**
- A standalone map serializes its live entries with their remaining TTLs. Listeners and settings are
  not saved.
- Its stream format is not compatible with `java.util.concurrent.ConcurrentHashMap`.
- Factory caches are not serializable: copy the contents into a map (`new HashMap<>(cache)`) first.

**8.33 Missing JVM flags.** An `IllegalAccessError` that mentions `jdk.internal.access` or
`jdk.internal.misc` means the `--add-exports` flags are missing in that JVM (§1.2). Check test
runners and IDE run configurations as well.

### Threads, locks and lifecycle

**8.34 `expireNow()` while holding a bin lock.** `expireNow()` waits for a running drain, and that
drain may be waiting for the bin lock the caller holds, so the two deadlock. Never call it from a
`compute`/`computeIfAbsent`/`computeIfPresent`/`merge` function or from a `SYNC_UNDER_LOCK`
listener. Everything else in the API is safe there: reads, `size()` and `nextExpiryDelay()` never
wait and never take a bin lock (architecture §9.1).

**8.35 A listener's `Error` reaches the writer, after the write.**
- An `Error` thrown by a listener (`AssertionError`, `StackOverflowError`, ...) is not swallowed like
  a `RuntimeException`, but it is held back:
  - every other listener still gets the event;
  - the map completes the operation: the entry is indexed for expiry and counted, and every entry
    of a `clear()` or an expiry batch is removed.
- Then the `Error` is rethrown to the thread that made the change, so a `put` can throw an
  `AssertionError` from a listener even though the entry was stored. On the timekeeper and event
  threads it is logged.
- Expiry events with synchronous delivery run on whichever thread removes the entry (§4.6). So an
  `Error` from an expiry listener can surface from an unrelated write, or from `expireNow()`. If
  that write's own listeners also failed, the first `Error` is thrown with the others attached as
  suppressed (at most 8).
- Before 2026-11-30 the `Error` escaped at once and left entries that were never removed, with wrong
  counts. Fixed.

**8.36 Redeploying in an application server.**
- OCHM keeps no per-thread state that pins its class loader. A `SYNC_AFTER_LOCK` delivery leaves on
  the writing thread only a small array of JDK types.
- So a container's pooled worker threads do not keep an undeployed application's class loader alive
  (tested by `ClassLoaderReleaseTest`).
- What does keep it alive is a factory that is not closed (§8.37). Close your factories when the
  application stops.
- Before 2026-11-30, that per-thread value was an OCHM object and pinned the class loader. Fixed.

**8.37 Factories that are never closed are never collected.** The timekeeper thread, and the event
threads once started, reference their factory, and the factory references all its caches. A
dropped factory that was not closed stays in memory with all its data, and its threads keep
running. Always `close()` factories (§7.1).

---

## 9. Quick reference

```java
// standalone
ExpiringMap<K,V> m = new ObservableConcurrentHashMap<>(capacity, defaultTtl);   // or (capacity) for no TTL
ExpiringMap<K,V> t = new ObservableConcurrentHashMap<>(capacity, defaultTtl, ticker);  // tests

// factory
CacheFactory f = CacheFactory.create(FactoryConfig.builder().name("app").build());
f.defineScheme("pattern-*", CacheConfig.builder().defaultTtl(ttl).build());
Cache<K,V> c = f.getCache("name");                       // scheme or factory default
Cache<K,V> d = f.getCache("name", CacheConfig.<K,V>builder()
        .defaultTtl(ttl).initialCapacity(n).clearEvents(ClearEvents.NONE)
        .defaultDelivery(Delivery.SYNC_AFTER_LOCK).build());
f.destroyCache("name");  f.destroyCacheNow("name");  f.flushEvents(timeout);  f.close();

// TTLs
c.put(k, v);  c.put(k, v, ttl);  c.put(k, v, ExpiringMap.EXPIRY_NEVER);  c.put(k, v, ExpiringMap.KEEP_TTL);
c.putIfAbsent(k, v, ttl);  c.replace(k, v, ttl);  c.replace(k, old, v, ttl);
c.setTtl(k, ttl);  c.getTtl(k);  c.defaultTtl();
c.expireNow();  c.expireNow(budget);  c.nextExpiryDelay(TimeUnit.MILLISECONDS);  c.expiryStats();

// events
c.addMapListener(l);  c.addMapListener(l, lite, Delivery.ASYNC);
c.addKeyListener(l, k);  c.addKeyListener(l, k, lite, Delivery.SYNC_UNDER_LOCK);
c.removeMapListener(l);  c.removeKeyListener(l, k);  c.setClearEvents(ClearEvents.PER_ENTRY);

// monitoring
CacheStats s = c.stats();   // name, size, expiry (expiredCount, drainRuns, drainBudgetExhausted), rejectedEvents
```

| Constant | Value |
|---|---|
| tick | 2²⁸ ns ≈ 268 ms; expiry is never early, at most one tick late |
| wheel revolution | 4096 ticks ≈ 18 min (`wheelSlots`) |
| cached-tick refresh | 2²⁵ ns ≈ 34 ms (`clockInterval`) |
| maintenance budget | 1024 nodes or 1 ms per run |
| event queue | 8192 writes per event thread |
| memory | entries without a TTL: as in the JDK map; with a TTL: +8 B (+16 B above 32 GB); keys and values extra; 16–34 KB per expiry shard |
