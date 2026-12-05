package org.ochm;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import org.junit.jupiter.api.Test;

/**
 * Stress tests for the parts the model check in {@link StressTest} does not
 * reach: the maximum size, listener Errors, listeners and compute functions
 * that call back into maps (deadlocks), memory over a long churn,
 * serialization and iteration racing writers, and caches destroyed while
 * written. Every test runs for {@code -Dstress.seconds} (default 6).
 *
 * <p>A hang is reported, with every thread's stack, instead of waiting for the
 * build's timeout: see {@link #joinAll}.
 */
class ExtendedStressTest {

    static final long SECONDS = StressTest.SECONDS;
    static final int THREADS = StressTest.THREADS;
    static final long TICK = StressTest.TICK;

    // ------------------------------------------------------------------ helpers

    /** Silences java.util.logging (listener failures are expected, and logged at WARNING). */
    static AutoCloseable quietLogs() {
        var root = java.util.logging.Logger.getLogger("");
        var old = root.getLevel();
        root.setLevel(java.util.logging.Level.OFF);
        return () -> root.setLevel(old);
    }

    /** Joins threads; if any is still running after the grace period, fails with every stack. */
    static void joinAll(List<Thread> threads, Duration grace) throws InterruptedException {
        var deadline = System.nanoTime() + grace.toNanos();
        for (var t : threads) {
            var left = deadline - System.nanoTime();
            if (left > 0)
                t.join(Math.max(1, left / 1_000_000));
        }
        var stuck = threads.stream().filter(Thread::isAlive).toList();
        if (!stuck.isEmpty()) {
            var sb = new StringBuilder("threads did not finish (deadlock or livelock?): " + stuck + "\n");
            for (var e : Thread.getAllStackTraces().entrySet()) {
                sb.append('"').append(e.getKey().getName()).append("\" ").append(e.getKey().getState()).append('\n');
                for (var f : e.getValue())
                    sb.append("    at ").append(f).append('\n');
            }
            fail(sb.toString());
        }
    }

    static Thread start(String name, List<Thread> threads, Runnable r) {
        var t = new Thread(r, name);
        t.setDaemon(true);                      // a stuck thread must not keep the fork alive
        threads.add(t);
        t.start();
        return t;
    }

    static ObservableConcurrentHashMap<?, ?> impl(Cache<?, ?> c) {
        return (ObservableConcurrentHashMap<?, ?>) c;
    }

    /** Waits until every timed entry is past its deadline, then expires until nothing is left. */
    static void quiesce(Cache<Integer, Integer> c, long maxTtlMillis) throws InterruptedException {
        Thread.sleep(maxTtlMillis + 2 * TICK / 1_000_000 + 100);
        for (var zeros = 0; zeros < 2; ) {
            try {
                zeros = (c.expireNow() == 0) ? zeros + 1 : 0;
            } catch (AssertionError expectedFromThrowingListener) {
                zeros = 0;
            }
        }
    }

    // ------------------------------------------------------------------ maximum size

    /**
     * Many threads insert, expire and remove around a maximum size. The size
     * may overshoot only by in-flight inserts; every dropped insert is counted
     * once and reported once to every listener in every mode, with cause
     * MAP_FULL; dropped inserts produce no other event (the under-lock shadow
     * replays exactly and equals the map).
     */
    @Test
    void maxSizeHoldsAndEveryRejectionIsReportedOnce() throws Exception {
        final int max = 4_000;
        var err = new StressTest.Errors();
        try (var f = CacheFactory.create(FactoryConfig.builder().name("x-max")
                .eventThreads(StressTest.EVENT_THREADS).eventQueueCapacity(1 << 18).build())) {
            Cache<Integer, Integer> c = f.getCache("c", CacheConfig.<Integer, Integer>builder()
                .defaultTtl(Duration.ofMillis(300)).maxSize(max).initialCapacity(16).build());
            var underLock = new EventShadow("underLock", true);
            c.addMapListener(underLock, false, Delivery.SYNC_UNDER_LOCK);
            // The exact entry count: each insert and delete is reported under its
            // bin lock, so this counter follows the map's real size, step by step.
            // (The map's own striped counter, read without locking, is no snapshot:
            // a sum can see an insert but miss an earlier removal, and so read
            // tens above the true size under heavy churn.)
            var exact = new AtomicLong();
            var exactPeak = new AtomicLong();
            c.addMapListener(new MapListener<Integer, Integer>() {
                @Override public void entryInserted(MapEvent<Integer, Integer> e) {
                    exactPeak.accumulateAndGet(exact.incrementAndGet(), Math::max);
                }
                @Override public void entryDeleted(MapEvent<Integer, Integer> e) {
                    exact.decrementAndGet();
                }
            }, true, Delivery.SYNC_UNDER_LOCK);
            Delivery[] modes = {Delivery.SYNC_UNDER_LOCK, Delivery.SYNC_AFTER_LOCK, Delivery.ASYNC};
            var full = new LongAdder[modes.length];
            for (var i = 0; i < modes.length; i++) {
                var counter = full[i] = new LongAdder();
                var mode = modes[i];
                c.addMapListener(new MapListener<Integer, Integer>() {
                    @Override public void rejectItem(MapEvent<Integer, Integer> e) {
                        if (!e.isMapFull())
                            return;                     // an async queue rejection, not ours
                        counter.increment();
                        if (e.getId() != MapEvent.ENTRY_INSERTED || e.isSynthetic() || e.isExpired())
                            err.add(mode + ": bad MAP_FULL event " + e);
                    }
                }, false, mode);
            }
            var stop = new AtomicBoolean();
            var ops = new LongAdder();
            List<Thread> threads = new ArrayList<>();
            for (var t = 0; t < THREADS; t++) {
                final long seed = System.nanoTime() + t;
                start("max-" + t, threads, () -> {
                    var r = new SplittableRandom(seed);
                    try {
                        while (!stop.get()) {
                            Integer k = r.nextInt(40_000);
                            int v = r.nextInt(1 << 30) + 1;
                            switch (r.nextInt(10)) {
                                case 0, 1 -> c.put(k, v);
                                case 2 -> c.put(k, v, r.nextInt(30) == 0 ? ExpiringMap.EXPIRY_NEVER
                                                                         : Duration.ofMillis(20 + r.nextInt(700)));
                                case 3 -> c.putIfAbsent(k, v);
                                case 4 -> c.computeIfAbsent(k, kk -> v);
                                case 5 -> c.compute(k, (kk, o) -> (o == null || r.nextBoolean()) ? v : null);
                                case 6 -> c.merge(k, v, (a, b) -> a ^ b);
                                case 7 -> {
                                    var added = ((ObservableConcurrentHashMap<Integer, Integer>) c).keySet(v).add(k);
                                    // add() true means the key is now present, or was just
                                    // removed/expired by another thread: only check "false"
                                    if (!added && c.get(k) == null && c.rejectedInsertCount() == 0)
                                        err.add("keySet.add(" + k + ") false with no rejection and no entry");
                                }
                                case 8 -> c.remove(k);
                                default -> c.get(k);
                            }
                            ops.increment();
                        }
                    } catch (Throwable e) {
                        err.add(Thread.currentThread().getName() + " threw " + e);
                    }
                });
            }
            // The documented bound is "a few entries per writing thread": a writer can
            // pass the size check while others have inserted but not yet counted, and
            // the unlocked counter sum can miss increments. 8 per writer is generous
            // for that and still catches any path that inserts without the check.
            long bound = max + 8L * THREADS, counterPeak = 0;
            var end = System.nanoTime() + Duration.ofSeconds(SECONDS).toNanos();
            while (System.nanoTime() < end) {
                counterPeak = Math.max(counterPeak, impl(c).mappingCountNoDrain());
                Thread.sleep(1);
            }
            stop.set(true);
            joinAll(threads, Duration.ofSeconds(30));
            err.assertNone("during");
            long peak = exactPeak.get();
            assertTrue(peak <= bound, "the map held " + peak + " entries (max " + max + ", bound " + bound + ")");

            // never-expiring entries can stay: remove them so the end state is exact
            quiesce(c, 800);
            assertTrue(f.flushEvents(Duration.ofSeconds(30)), "async events flushed");
            Map<Integer, Integer> actual = new HashMap<>(c);
            assertEquals(List.of(), underLock.errorsOutsideGaps(), "under-lock transitions");
            assertEquals(actual, underLock.shadow, "under-lock shadow equals the map");
            assertEquals(actual.size(), impl(c).mappingCountNoDrain(), "count equals the entries");
            long rejected = c.rejectedInsertCount();
            assertTrue(rejected > 0, "the test never filled the map");
            for (var i = 0; i < modes.length; i++)
                assertEquals(rejected, full[i].sum(), modes[i] + ": MAP_FULL reports = rejectedInsertCount");
            assertEquals(underLock.expired.sum(), c.expiryStats().expiredCount(), "EXPIRED deletes = expiredCount");
            err.assertNone("after");
            assertEquals(actual.size(), exact.get(), "the exact counter equals the entries");
            System.out.printf("maxSize: %,d ops, %,d rejected inserts, entries peak %,d, counter-sum peak %,d"
                              + " (max %,d, bound %,d)%n", ops.sum(), rejected, peak, counterPeak, max, bound);
        }
    }

    // ------------------------------------------------------------------ listener Errors

    /**
     * Listeners in every mode throw Errors (AssertionError) at random. Each
     * reaches the writing thread (sync modes) or is logged (async, expiry on
     * the timekeeper), and none may leave the map inconsistent: the ordered
     * shadow of a well-behaved listener still replays exactly, counts match
     * the entries, every entry expires and the expiry index ends empty.
     */
    @Test
    void listenerErrorsNeverCorruptTheMap() throws Exception {
        var err = new StressTest.Errors();
        var thrown = new LongAdder();
        try (var quiet = quietLogs();
             var f = CacheFactory.create(FactoryConfig.builder().name("x-errors")
                .eventThreads(StressTest.EVENT_THREADS).eventQueueCapacity(1 << 18).build())) {
            Cache<Integer, Integer> c = f.getCache("c", CacheConfig.<Integer, Integer>builder()
                .defaultTtl(Duration.ofMillis(200)).initialCapacity(16).clearEvents(ClearEvents.PER_ENTRY).build());
            var underLock = new EventShadow("underLock", true);
            c.addMapListener(underLock, false, Delivery.SYNC_UNDER_LOCK);
            java.util.function.Supplier<MapListener<Integer, Integer>> thrower = () -> new MapListener<Integer, Integer>() {
                void maybeThrow(MapEvent<Integer, Integer> e) {
                    if (java.util.concurrent.ThreadLocalRandom.current().nextInt(100) == 0)
                        throw new AssertionError("listener failure on " + e);
                }
                @Override public void entryInserted(MapEvent<Integer, Integer> e) { maybeThrow(e); }
                @Override public void entryUpdated(MapEvent<Integer, Integer> e) { maybeThrow(e); }
                @Override public void entryDeleted(MapEvent<Integer, Integer> e) { maybeThrow(e); }
            };
            // a thrower in each of the three modes, after the shadow's registration
            c.addMapListener(thrower.get(), false, Delivery.SYNC_UNDER_LOCK);
            c.addMapListener(thrower.get(), true, Delivery.SYNC_AFTER_LOCK);
            c.addMapListener(thrower.get(), false, Delivery.ASYNC);
            var stop = new AtomicBoolean();
            var ops = new LongAdder();
            List<Thread> threads = new ArrayList<>();
            for (var t = 0; t < THREADS; t++) {
                final long seed = System.nanoTime() + t;
                final boolean clearer = t == 0;
                start("err-" + t, threads, () -> {
                    var r = new SplittableRandom(seed);
                    while (!stop.get()) {
                        try {
                            Integer k = r.nextInt(5_000);
                            int v = r.nextInt(1 << 30) + 1;
                            switch (r.nextInt(clearer ? 11 : 10)) {
                                case 0, 1 -> c.put(k, v);
                                case 2 -> c.put(k, v, Duration.ofMillis(10 + r.nextInt(400)));
                                case 3 -> c.putIfAbsent(k, v);
                                case 4 -> c.computeIfAbsent(k, kk -> v);
                                case 5 -> c.compute(k, (kk, o) -> r.nextBoolean() ? v : null);
                                case 6 -> c.merge(k, v, (a, b) -> a ^ b);
                                case 7 -> c.setTtl(k, Duration.ofMillis(10 + r.nextInt(400)));
                                case 8 -> c.remove(k);
                                case 9 -> c.get(k);
                                default -> { c.clear(); Thread.sleep(5); }
                            }
                            ops.increment();
                        } catch (AssertionError expected) {
                            thrown.increment();
                        } catch (Throwable e) {
                            err.add(Thread.currentThread().getName() + " threw " + e);
                            return;
                        }
                    }
                });
            }
            Thread.sleep(Duration.ofSeconds(SECONDS).toMillis());
            stop.set(true);
            joinAll(threads, Duration.ofSeconds(30));
            err.assertNone("during");
            quiesce(c, 410);
            assertTrue(f.flushEvents(Duration.ofSeconds(30)), "async events flushed");
            var m = impl(c);
            assertEquals(List.of(), underLock.errorsOutsideGaps(), "under-lock transitions");
            assertEquals(Map.of(), new HashMap<>(c), "every entry has a TTL: all expired");
            assertEquals(Map.of(), underLock.shadow, "the shadow saw every removal");
            assertEquals(0, m.mappingCountNoDrain(), "the count went back to zero");
            assertEquals(0, m.indexStats()[0], "the expiry index is empty after every deadline passed");
            assertEquals(underLock.expired.sum(), c.expiryStats().expiredCount(), "EXPIRED deletes = expiredCount");
            assertTrue(thrown.sum() > 0, "no listener Error reached a writer");
            System.out.printf("listenerErrors: %,d ops, %,d Errors rethrown to writers%n", ops.sum(), thrown.sum());
        }
    }

    // ------------------------------------------------------------------ re-entrancy, deadlocks

    /**
     * Everything that calls back into maps at once: compute functions that read
     * the map they run in (expired hits trigger lock-free maintenance while the
     * bin lock is held), under-lock listeners that read both maps, after-lock
     * listeners that write to both maps, expireNow, nextExpiryDelay, size and
     * iteration from other threads, two caches on one factory and its
     * timekeeper. Nothing may deadlock, throw, or lose count.
     */
    @Test
    void reentrantListenersAndComputeReadsNeverDeadlock() throws Exception {
        var err = new StressTest.Errors();
        try (var f = CacheFactory.create(FactoryConfig.builder().name("x-reentrant")
                .eventThreads(2).eventQueueCapacity(1 << 16).build())) {
            Cache<Integer, Integer> a = f.getCache("a", CacheConfig.<Integer, Integer>builder()
                .defaultTtl(Duration.ofMillis(100)).initialCapacity(16).build());
            Cache<Integer, Integer> b = f.getCache("b", CacheConfig.<Integer, Integer>builder()
                .defaultTtl(Duration.ofMillis(150)).initialCapacity(16).expiryShards(8).build());
            final int keys = 2_000, echo = 1_000_000;
            a.addMapListener(new MapListener<Integer, Integer>() {
                @Override public void entryInserted(MapEvent<Integer, Integer> e) {
                    var k = e.getKey();
                    if (k < echo) {                     // a write to each map, outside the lock
                        b.put(k, k, Duration.ofMillis(5 + k % 200));
                        a.put(k + echo, k, Duration.ofMillis(5 + k % 50));
                    }
                }
            }, false, Delivery.SYNC_AFTER_LOCK);
            a.addMapListener(new MapListener<Integer, Integer>() {
                @Override public void entryUpdated(MapEvent<Integer, Integer> e) {
                    var k = e.getKey();
                    a.get((k + 7) % keys);              // reads under a's bin lock
                    b.get(k % keys);
                    a.containsKey(k + echo);
                }
                @Override public void entryDeleted(MapEvent<Integer, Integer> e) {
                    a.size();
                    b.get(e.getKey() % keys);
                }
            }, false, Delivery.SYNC_UNDER_LOCK);
            b.addMapListener(new MapListener<Integer, Integer>() {
                @Override public void entryInserted(MapEvent<Integer, Integer> e) {
                    a.get(e.getKey());                  // b's lock held, reading a
                }
                @Override public void entryDeleted(MapEvent<Integer, Integer> e) {
                    a.get(e.getKey() + echo);
                }
            }, false, Delivery.SYNC_UNDER_LOCK);
            b.addMapListener(new MapListener<Integer, Integer>() {
                @Override public void entryDeleted(MapEvent<Integer, Integer> e) {
                    if (e.isExpired())
                        a.remove(e.getKey() + echo);    // an expiry (maybe in a drain) writing to a
                }
            }, false, Delivery.ASYNC);
            var stop = new AtomicBoolean();
            var ops = new LongAdder();
            List<Thread> threads = new ArrayList<>();
            for (var t = 0; t < THREADS; t++) {
                final long seed = System.nanoTime() + t;
                start("re-" + t, threads, () -> {
                    var r = new SplittableRandom(seed);
                    try {
                        while (!stop.get()) {
                            Integer k = r.nextInt(keys);
                            int v = r.nextInt(1 << 30) + 1;
                            switch (r.nextInt(8)) {
                                case 0 -> a.compute(k, (kk, o) -> {
                                    a.get((kk + 1) % keys);         // same map, other bins, maybe expired
                                    a.get(kk + echo);
                                    a.size();
                                    b.get(kk);
                                    return r.nextInt(4) == 0 ? null : v;
                                });
                                case 1 -> a.computeIfAbsent(k, kk -> { a.mappingCount(); b.get(kk); return v; });
                                case 2 -> a.merge(k, v, (x, y) -> { a.isEmpty(); return x ^ y; });
                                case 3 -> b.compute(k, (kk, o) -> { a.get(kk); b.get((kk + 3) % keys); return v; });
                                case 4 -> a.put(k, v, Duration.ofMillis(1 + r.nextInt(100)));
                                case 5 -> a.remove(k);
                                case 6 -> a.setTtl(k, Duration.ofMillis(1 + r.nextInt(100)));
                                default -> b.put(k, v);
                            }
                            ops.increment();
                        }
                    } catch (Throwable e) {
                        err.add(Thread.currentThread().getName() + " threw " + e);
                    }
                });
            }
            var maintenance = new LongAdder();
            start("re-maint", threads, () -> {
                try {
                    while (!stop.get()) {
                        a.expireNow(64);
                        b.expireNow();
                        a.nextExpiryDelay(java.util.concurrent.TimeUnit.NANOSECONDS);
                        b.nextExpiryDelay(java.util.concurrent.TimeUnit.NANOSECONDS);
                        maintenance.increment();
                    }
                } catch (Throwable e) {
                    err.add("maintenance threw " + e);
                }
            });
            start("re-iter", threads, () -> {
                try {
                    while (!stop.get()) {
                        long n = 0;
                        for (var e : a.entrySet())
                            if (e.getKey() == null || e.getValue() == null) err.add("null in entrySet");
                            else n++;
                        for (var v : b.values())
                            if (v == null) err.add("null in values");
                        if (n < 0) err.add("impossible");
                        a.hashCode();
                    }
                } catch (Throwable e) {
                    err.add("iterator threw " + e);
                }
            });
            Thread.sleep(Duration.ofSeconds(SECONDS).toMillis());
            stop.set(true);
            joinAll(threads, Duration.ofSeconds(60));
            err.assertNone("during");
            assertTrue(f.flushEvents(Duration.ofSeconds(30)), "async events flushed");
            // b's ASYNC listener may still write to a while we wait: settle in rounds
            for (var round = 0; round < 3; round++) {
                quiesce(b, 210);
                quiesce(a, 110);
                assertTrue(f.flushEvents(Duration.ofSeconds(30)), "async events flushed");
            }
            for (var c : List.of(a, b)) {
                var live = new HashMap<>(c);
                assertEquals(live.size(), impl(c).mappingCountNoDrain(), c.name() + ": count equals the entries");
                for (var e : live.entrySet())
                    assertEquals(ExpiringMap.EXPIRY_NEVER, c.getTtl(e.getKey()), c.name() + ": a timed entry survived: " + e);
            }
            System.out.printf("reentrant: %,d ops, %,d maintenance loops%n", ops.sum(), maintenance.sum());
        }
    }

    // ------------------------------------------------------------------ memory

    /**
     * Long churn must reach a steady heap: fresh keys with short TTLs, removes,
     * overwrites and TTL changes on a standalone map and on a factory cache with
     * listeners, while caches with listeners and entries are created and
     * destroyed. Live heap (after full GCs) late in the run must not exceed the
     * early steady state by more than a margin.
     */
    @Test
    void longChurnReachesASteadyHeap() throws Exception {
        var err = new StressTest.Errors();
        var seconds = Math.max(12, SECONDS);
        try (var f = CacheFactory.create(FactoryConfig.builder().name("x-memory")
                .eventThreads(2).eventQueueCapacity(1 << 16).build())) {
            var standalone = new ObservableConcurrentHashMap<Integer, Integer>(16, Duration.ofMillis(100));
            Cache<Integer, Integer> cache = f.getCache("c", CacheConfig.<Integer, Integer>builder()
                .defaultTtl(Duration.ofMillis(100)).build());
            var events = new LongAdder();
            cache.addMapListener(new MapListener<Integer, Integer>() {
                @Override public void entryDeleted(MapEvent<Integer, Integer> e) { events.increment(); }
            }, true, Delivery.ASYNC);
            cache.addMapListener(new MapListener<Integer, Integer>() {
                @Override public void entryInserted(MapEvent<Integer, Integer> e) { events.increment(); }
            }, false, Delivery.SYNC_AFTER_LOCK);
            var stop = new AtomicBoolean();
            var ops = new LongAdder();
            var fresh = new AtomicInteger();
            List<Thread> threads = new ArrayList<>();
            for (var t = 0; t < Math.max(2, THREADS - 2); t++) {
                final long seed = System.nanoTime() + t;
                start("mem-" + t, threads, () -> {
                    var r = new SplittableRandom(seed);
                    try {
                        while (!stop.get()) {
                            var map = r.nextBoolean() ? standalone : (Map<Integer, Integer>) cache;
                            var timed = (ExpiringMap<Integer, Integer>) map;
                            int k = fresh.incrementAndGet() & 0x3FFFFFFF;   // fresh, wraps after 2^30
                            switch (r.nextInt(6)) {
                                case 0, 1 -> timed.put(k, k, Duration.ofMillis(1 + r.nextInt(150)));
                                case 2 -> { map.put(k, k); map.remove(k - r.nextInt(1000)); }
                                case 3 -> { timed.put(k, k, Duration.ofHours(1)); map.remove(k); }
                                case 4 -> { map.put(k & 0xFFFF, k); timed.setTtl(k & 0xFFFF, Duration.ofMillis(50)); }
                                default -> map.get(k - r.nextInt(10_000));
                            }
                            ops.increment();
                        }
                    } catch (Throwable e) {
                        err.add(Thread.currentThread().getName() + " threw " + e);
                    }
                });
            }
            var cachesMade = new LongAdder();
            start("mem-caches", threads, () -> {          // create, fill, destroy
                try {
                    for (var i = 0; !stop.get(); i++) {
                        var name = "tmp-" + i;
                        Cache<Integer, Integer> t = f.getCache(name, CacheConfig.<Integer, Integer>builder()
                            .defaultTtl(Duration.ofMinutes(10)).build());
                        t.addMapListener(new MapListener<Integer, Integer>() {}, false, Delivery.ASYNC);
                        t.addMapListener(new MapListener<Integer, Integer>() {}, false, Delivery.SYNC_UNDER_LOCK);
                        for (var k = 0; k < 2_000; k++)
                            t.put(k, k);
                        if ((i & 1) == 0) f.destroyCache(name); else f.destroyCacheNow(name);
                        cachesMade.increment();
                    }
                } catch (Throwable e) {
                    err.add("cache churn threw " + e);
                }
            });
            var mx = java.lang.management.ManagementFactory.getMemoryMXBean();
            List<Long> samples = new ArrayList<>();
            for (var s = 0; s < seconds; s++) {
                Thread.sleep(1000);
                System.gc();
                System.gc();
                samples.add(mx.getHeapMemoryUsage().getUsed());
            }
            stop.set(true);
            joinAll(threads, Duration.ofSeconds(30));
            err.assertNone("during");
            // steady state: the first two seconds are warm-up
            var third = (samples.size() - 2) / 3;
            long early = samples.subList(2, 2 + third).stream().mapToLong(Long::longValue).max().orElseThrow();
            long late = samples.subList(samples.size() - third, samples.size()).stream()
                .mapToLong(Long::longValue).min().orElseThrow();
            System.out.printf("memory: %,d ops, %,d caches made and destroyed, live heap MB %s%n",
                ops.sum(), cachesMade.sum(), samples.stream().map(b -> b / 1_000_000).toList());
            assertTrue(late <= early * 3 / 2 + 64_000_000L,
                "live heap grew from " + early / 1_000_000 + " MB to " + late / 1_000_000 + " MB: " + samples);
            // after the churn, everything timed expires and the indexes empty out
            // Two passes: expireNow drains the shards one after another, and a shard
            // compacts against the live count of the whole map at that moment, which
            // still includes entries the later shards are about to expire. Its garbage
            // goes in the next drain (as it would with the next write or tick).
            Thread.sleep(200 + 3 * TICK / 1_000_000);
            for (var pass = 0; pass < 2; pass++) {
                standalone.expireNow();
                cache.expireNow();
            }
            for (var m : List.<ObservableConcurrentHashMap<?, ?>>of(standalone, impl(cache))) {
                long timed = 0;
                for (var k : m.keySet())
                    if (!ExpiringMap.EXPIRY_NEVER.equals(m.getTtl(k)))
                        timed++;
                assertTrue(m.indexStats()[0] <= 2L * timed + 2L * (ObservableConcurrentHashMap.WHEEL_SLOTS + 4096L)
                        * Math.max(1, m.expiryShardsInUse()),
                    "index holds " + m.indexStats()[0] + " nodes for " + timed + " timed entries");
            }
        }
    }

    // ------------------------------------------------------------------ serialization and iteration

    /**
     * Serialization, iteration, equals and hashCode racing writers. Every value
     * is a function of its key, so whatever weakly consistent snapshot a
     * reader gets, each entry it sees must be one that was written.
     */
    @Test
    void serializationAndIterationRacingWritersSeeOnlyWrittenEntries() throws Exception {
        var err = new StressTest.Errors();
        var m = new ObservableConcurrentHashMap<Integer, Integer>(16, Duration.ofMillis(300));
        m.setMaxSize(30_000);
        var stop = new AtomicBoolean();
        List<Thread> threads = new ArrayList<>();
        for (var t = 0; t < Math.max(2, THREADS / 2); t++) {
            final long seed = System.nanoTime() + t;
            start("ser-w" + t, threads, () -> {
                var r = new SplittableRandom(seed);
                try {
                    while (!stop.get()) {
                        int k = r.nextInt(50_000);
                        switch (r.nextInt(5)) {
                            case 0 -> m.put(k, k * 3);
                            case 1 -> m.put(k, k * 3, r.nextInt(10) == 0 ? ExpiringMap.EXPIRY_NEVER
                                                                        : Duration.ofMillis(1 + r.nextInt(500)));
                            case 2 -> m.remove(k);
                            case 3 -> m.computeIfAbsent(k, kk -> kk * 3);
                            default -> m.setTtl(k, Duration.ofMillis(1 + r.nextInt(500)));
                        }
                    }
                } catch (Throwable e) {
                    err.add(Thread.currentThread().getName() + " threw " + e);
                }
            });
        }
        var copies = new LongAdder();
        start("ser-s", threads, () -> {
            try {
                while (!stop.get()) {
                    var bytes = new ByteArrayOutputStream();
                    try (var out = new ObjectOutputStream(bytes)) { out.writeObject(m); }
                    @SuppressWarnings("unchecked")
                    var copy = (ObservableConcurrentHashMap<Integer, Integer>) new ObjectInputStream(
                        new ByteArrayInputStream(bytes.toByteArray())).readObject();
                    if (copy.maxSize() != 30_000) err.add("maxSize not restored: " + copy.maxSize());
                    for (var e : copy.entrySet()) {
                        if (e.getValue() != e.getKey() * 3) err.add("copy holds " + e);
                        var ttl = copy.getTtl(e.getKey());
                        if (ttl != null && !ttl.equals(ExpiringMap.EXPIRY_NEVER)
                            && ttl.compareTo(Duration.ofMillis(500).plusNanos(2 * TICK)) > 0)
                            err.add("copy TTL " + ttl + " for " + e);
                    }
                    copies.increment();
                }
            } catch (Throwable e) {
                err.add("serializer threw " + e);
            }
        });
        start("ser-i", threads, () -> {
            try {
                while (!stop.get()) {
                    for (var e : m.entrySet())
                        if (e.getValue() != e.getKey() * 3) err.add("entrySet holds " + e);
                    for (var k : m.keySet())
                        if (k < 0 || k >= 50_000) err.add("keySet holds " + k);
                    m.forEach(1, (k, v) -> { if (v != k * 3) err.add("forEach saw " + k + "=" + v); });
                    m.equals(new HashMap<>(m));
                    m.hashCode();
                }
            } catch (Throwable e) {
                err.add("iterator threw " + e);
            }
        });
        Thread.sleep(Duration.ofSeconds(SECONDS).toMillis());
        stop.set(true);
        joinAll(threads, Duration.ofSeconds(30));
        err.assertNone("serialization and iteration");
        assertTrue(copies.sum() > 0, "no copy was made");
        System.out.printf("serialization: %,d copies%n", copies.sum());
    }

    // ------------------------------------------------------------------ destroy racing writers

    /**
     * Caches destroyed (both ways) while threads write to them and listen. A
     * destroyed cache keeps working as a detached map; nothing throws, every
     * listener gets cacheDestroyed exactly once, and a later getCache makes a
     * new, empty cache.
     */
    @Test
    void destroyRacingWritersIsSafe() throws Exception {
        var err = new StressTest.Errors();
        try (var f = CacheFactory.create(FactoryConfig.builder().name("x-destroy")
                .eventThreads(2).eventQueueCapacity(1 << 12).build())) {
            var end = System.nanoTime() + Duration.ofSeconds(SECONDS).toNanos();
            long rounds = 0;
            for (var i = 0; System.nanoTime() < end; i++, rounds++) {
                var name = "d" + (i & 7);
                Cache<Integer, Integer> c = f.getCache(name, CacheConfig.<Integer, Integer>builder()
                    .defaultTtl(Duration.ofMillis(20)).maxSize(500).build());
                if (c.isDestroyed() || !c.isEmpty())
                    err.add("getCache returned a destroyed or non-empty cache");
                var destroyed = new AtomicInteger();
                Delivery[] modes = {Delivery.SYNC_UNDER_LOCK, Delivery.SYNC_AFTER_LOCK, Delivery.ASYNC};
                for (var mode : modes)
                    c.addMapListener(new MapListener<Integer, Integer>() {
                        @Override public void cacheDestroyed(ObservableMap<Integer, Integer> source) {
                            destroyed.incrementAndGet();
                        }
                    }, false, mode);
                var stop = new AtomicBoolean();
                List<Thread> threads = new ArrayList<>();
                for (var t = 0; t < 4; t++) {
                    final long seed = System.nanoTime() + t;
                    start("dw-" + t, threads, () -> {
                        var r = new SplittableRandom(seed);
                        try {
                            while (!stop.get()) {
                                int k = r.nextInt(1_000);
                                switch (r.nextInt(4)) {
                                    case 0 -> c.put(k, k);
                                    case 1 -> c.compute(k, (kk, o) -> o == null ? kk : null);
                                    case 2 -> c.remove(k);
                                    default -> c.get(k);
                                }
                            }
                        } catch (Throwable e) {
                            err.add("writer on " + name + " threw " + e);
                        }
                    });
                }
                Thread.sleep(1 + (i % 5));
                if ((i & 1) == 0) f.destroyCache(name); else f.destroyCacheNow(name);
                Thread.sleep(1);
                stop.set(true);
                joinAll(threads, Duration.ofSeconds(30));
                if (!c.isDestroyed()) err.add(name + " not marked destroyed");
                if (destroyed.get() != modes.length)
                    err.add(name + ": cacheDestroyed calls " + destroyed.get() + ", expected " + modes.length);
            }
            err.assertNone("destroy race");
            System.out.printf("destroy: %,d caches destroyed while written%n", rounds);
        }
    }
}
