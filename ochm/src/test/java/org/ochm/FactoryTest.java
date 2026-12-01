package org.ochm;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.NotSerializableException;
import java.io.ObjectOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class FactoryTest {

    static final long TICK = 1L << 28;
    static final Duration NEVER = ExpiringMap.EXPIRY_NEVER;

    final ManualTicker ticker = new ManualTicker();
    final List<CacheFactory> opened = new ArrayList<>();

    CacheFactory factory(FactoryConfig.TimekeeperMode mode, boolean fallback) {
        var f = CacheFactory.create(FactoryConfig.builder()
            .name("test").ticker(ticker).timekeeper(mode).callerFallback(fallback).build());
        opened.add(f);
        return f;
    }

    CacheFactory manual() { return factory(FactoryConfig.TimekeeperMode.MANUAL, true); }

    static CacheConfig<String,Integer> ttl(Duration d) {
        return CacheConfig.<String,Integer>builder().defaultTtl(d).build();
    }

    @AfterEach
    void closeAll() {
        opened.forEach(CacheFactory::close);
    }

    // ---- registry

    @Test
    void listenersSeeTheCacheThroughObservableMap() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("obs");
        ObservableMap<String,Integer> asMap = c;            // a Cache is an ObservableMap
        List<ObservableMap<String,Integer>> sources = new ArrayList<>();
        asMap.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<String,Integer> e) { sources.add(e.getSource()); }
            public void cacheDestroyed(ObservableMap<String,Integer> m) { sources.add(m); }
        }, false, Delivery.SYNC_AFTER_LOCK);
        c.put("a", 1);
        f.destroyCache("obs");
        assertEquals(2, sources.size());
        assertSame(c, sources.get(0));
        assertSame(c, sources.get(1));
    }

    @Test
    void sameNameSameInstanceAndCachesAreIndependent() {
        var f = manual();
        Cache<String,Integer> a = f.getCache("a");
        Cache<String,Integer> b = f.getCache("b");
        assertSame(a, f.getCache("a"));
        assertNotSame(a, b);
        a.put("k", 1);
        assertNull(b.get("k"));
        assertEquals(Set.of("a", "b"), f.cacheNames());
        assertEquals("a", a.name());
        assertSame(f, a.factory());
        assertEquals(new CacheStats("a", 1, new ExpiryStats(0, 0, 0), 0), a.stats());
    }

    @Test
    void conflictingConfigIsRejected() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofMinutes(5)));
        assertSame(c, f.getCache("c", ttl(Duration.ofMinutes(5))));   // equal config: fine
        assertThrows(IllegalStateException.class, () -> f.getCache("c", ttl(Duration.ofMinutes(6))));
        assertSame(c, f.getCache("c"));                                 // no config: existing cache
        assertEquals(Duration.ofMinutes(5), c.defaultTtl());
    }

    @Test
    void expiryShardsIsValidatedKeptInTheConfigAndLimitsTheShards() throws Exception {
        for (var bad : new int[] {-1, 3, 6, 16})
            assertThrows(IllegalArgumentException.class, () -> CacheConfig.builder().expiryShards(bad));
        var one = CacheConfig.<Integer,Integer>builder().defaultTtl(Duration.ofMinutes(5)).expiryShards(1).build();
        var four = one.toBuilder().expiryShards(4).build();
        assertEquals(0, CacheConfig.defaults().expiryShards(), "0 = one per 4 CPUs");
        assertEquals(1, one.expiryShards());
        assertNotEquals(one, four, "the shard count is part of the configuration");
        assertTrue(four.toString().contains("expiryShards=4"), four.toString());
        var f = manual();
        var c1 = (ObservableConcurrentHashMap<Integer,Integer>) f.getCache("one", one);
        var c4 = (ObservableConcurrentHashMap<Integer,Integer>) f.getCache("four", four);
        assertThrows(IllegalStateException.class, () -> f.getCache("one", four));
        var ts = new ArrayList<Thread>();
        for (var t = 0; t < 16; t++) {           // 16 threads: several probes, so several shards
            var id = t;
            ts.add(Thread.ofPlatform().start(() -> {
                for (var i = 0; i < 1_000; i++) {
                    c1.put(id * 10_000 + i, i);
                    c4.put(id * 10_000 + i, i);
                }
            }));
        }
        for (var t : ts) t.join();
        assertEquals(1, c1.expiryShardsInUse());
        var used = c4.expiryShardsInUse();
        assertTrue(used > 1 && used <= 4, "16 writers on 4 shards used " + used);
    }

    @Test
    void schemesPickTheMostSpecificPattern() {
        var f = manual();
        f.defineScheme("session-*", ttl(Duration.ofMinutes(30)));
        f.defineScheme("session-admin-*", ttl(Duration.ofMinutes(5)));
        f.defineScheme("*-log", CacheConfig.builder().clearEvents(ClearEvents.CLEARED).build());
        assertEquals(Duration.ofMinutes(30), f.getCache("session-users").defaultTtl());
        assertEquals(Duration.ofMinutes(5), f.getCache("session-admin-x").defaultTtl());
        assertEquals(ClearEvents.CLEARED, f.getCache("audit-log").getClearEvents());
        assertEquals(NEVER, f.getCache("other").defaultTtl());
        assertEquals(CacheConfig.defaults(), f.configFor("session"));    // "session" has no '-'
        assertEquals(CacheConfig.defaults(), f.configFor("session.a+b")); // regex chars are literal
    }

    @Test
    void destroyClearsSilentlyAndTellsListenersOnce() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("c",
            CacheConfig.<String,Integer>builder().clearEvents(ClearEvents.PER_ENTRY).build());
        List<String> got = Collections.synchronizedList(new ArrayList<>());
        c.addMapListener(new MapListener<>() {
            public void entryDeleted(MapEvent<String,Integer> e) { got.add("deleted " + e.getKey()); }
            public void cacheDestroyed(ObservableMap<String,Integer> m) { got.add("destroyed"); }
        });
        c.put("a", 1);
        c.put("b", 2);
        f.destroyCache("c");
        assertEquals(List.of("destroyed"), got);
        assertTrue(c.isDestroyed());
        assertTrue(c.isEmpty());
        assertFalse(f.cacheNames().contains("c"));
        Cache<String,Integer> again = f.getCache("c");
        assertNotSame(c, again);
        c.put("late", 1);                                   // detached: no listeners left
        assertEquals(List.of("destroyed"), got);
        f.destroyCache("missing");                           // no-op
    }

    @Test
    void closeDestroysEverythingAndStopsTheTimekeeper() throws Exception {
        var f = CacheFactory.create(FactoryConfig.builder().name("closing").build());
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofMinutes(1)));
        c.put("k", 1);                                       // first TTL write starts the thread
        assertTrue(timekeeperAlive("closing-timekeeper"));
        f.close();
        f.close();                                           // idempotent
        assertTrue(c.isDestroyed());
        assertFalse(timekeeperAlive("closing-timekeeper"));
        assertThrows(IllegalStateException.class, () -> f.getCache("d"));
    }

    @Test
    void oneTimekeeperThreadForManyCaches() {
        var f = CacheFactory.create(FactoryConfig.builder().name("many").build());
        opened.add(f);
        assertFalse(timekeeperAlive("many-timekeeper"));     // lazy: no TTL written yet
        for (var i = 0; i < 50; i++)
            f.<String,Integer>getCache("c" + i, ttl(Duration.ofMinutes(1))).put("k", i);
        var n = Thread.getAllStackTraces().keySet().stream()
            .filter(t -> t.getName().equals("many-timekeeper")).count();
        assertEquals(1, n);
    }

    static boolean timekeeperAlive(String name) {
        return Thread.getAllStackTraces().keySet().stream()
            .anyMatch(t -> t.getName().equals(name) && t.isAlive());
    }

    @Test
    void defaultFactoryIsSharedUntilClosed() {
        var d = CacheFactory.getDefault();
        assertSame(d, CacheFactory.getDefault());
        d.close();
        var d2 = CacheFactory.getDefault();
        assertNotSame(d, d2);
        assertFalse(d2.isClosed());
    }

    @Test
    void cachesAreNotSerializable() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("c");
        c.put("a", 1);
        assertThrows(NotSerializableException.class,
            () -> new ObjectOutputStream(new ByteArrayOutputStream()).writeObject(c));
    }

    @Test
    void configDefaultDeliveryIsUsedByShortRegistrations() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("c",
            CacheConfig.<String,Integer>builder().defaultDelivery(Delivery.SYNC_UNDER_LOCK).build());
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        c.addMapListener(new MapListener<>() {                 // config default: under the lock
            public void entryInserted(MapEvent<String,Integer> e) { order.add("A"); }
        });
        c.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<String,Integer> e) { order.add("B"); }
        }, false, Delivery.SYNC_AFTER_LOCK);
        c.put("k", 1);
        assertEquals(List.of("A", "B"), order);
    }

    // ---- timekeeper (manual mode: deterministic)

    @Test
    void readsUseTheCachedTickAndTheTimekeeperExpires() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofSeconds(1)));
        List<MapEvent<String,Integer>> deleted = Collections.synchronizedList(new ArrayList<>());
        c.addMapListener(new MapListener<>() {
            public void entryDeleted(MapEvent<String,Integer> e) { deleted.add(e); }
        });
        c.put("k", 1);
        ticker.advance(Duration.ofMillis(1500));             // past the deadline, real clock
        assertEquals(1, c.get("k"));                          // cached tick not yet advanced
        f.runTimekeeper();                                    // publishes the tick and drains
        assertNull(c.get("k"));
        assertEquals(1, deleted.size());
        assertTrue(deleted.get(0).isExpired());
        assertEquals(1, c.expiryStats().expiredCount());
    }

    @Test
    void callersDoNotDrainWhileTheTimekeeperKeepsUp() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofSeconds(1)));
        for (var i = 0; i < 100; i++) c.put("k" + i, i);
        ticker.advance(Duration.ofMillis(900));                // tick 4: nothing due yet
        f.runTimekeeper();
        ticker.advance(Duration.ofMillis(400));                // tick 5: due, timekeeper 1 tick behind
        c.put("other", 1);
        c.size();
        assertEquals(0, c.expiryStats().expiredCount());       // no caller paid for cleanup
        f.runTimekeeper();
        assertEquals(100, c.expiryStats().expiredCount());
    }

    @Test
    void callersTakeOverWhenTheTimekeeperFallsBehind() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofSeconds(1)));
        for (var i = 0; i < 100; i++) c.put("k" + i, i);
        f.runTimekeeper();
        ticker.advance(Duration.ofSeconds(3));                 // timekeeper "stalled" for ~11 ticks
        c.put("other", 1);                                     // fallback: the caller drains
        assertEquals(100, c.expiryStats().expiredCount());
    }

    @Test
    void withoutFallbackOnlyTheTimekeeperDrains() {
        var f = factory(FactoryConfig.TimekeeperMode.MANUAL, false);
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofSeconds(1)));
        for (var i = 0; i < 10; i++) c.put("k" + i, i);
        ticker.advance(Duration.ofSeconds(30));
        c.put("other", 1);
        c.size();
        assertEquals(0, c.expiryStats().expiredCount());
        f.runTimekeeper();
        assertEquals(10, c.expiryStats().expiredCount());
    }

    /**
     * The timekeeper's work list must hold caches by identity: maps are equal
     * when their contents are, so two empty caches are equal to each other.
     */
    @Test
    void timekeeperServesEqualCachesSeparately() {
        var f = factory(FactoryConfig.TimekeeperMode.MANUAL, false);
        Cache<String,Integer> a = f.getCache("a", ttl(Duration.ofSeconds(1)));
        Cache<String,Integer> b = f.getCache("b", ttl(Duration.ofSeconds(1)));
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofSeconds(1)));
        a.put("x", 1);
        a.remove("x");                                  // a is empty again, and on the list
        b.put("y", 2);                                  // b's index is created while b is empty, too
        c.put("z", 3);
        f.destroyCache("a");                            // a and an emptied b are equal: must not drop b
        ticker.advance(Duration.ofSeconds(3));
        f.runTimekeeper();
        assertEquals(1, b.expiryStats().expiredCount(), "b not drained by the timekeeper");
        assertEquals(1, c.expiryStats().expiredCount(), "c not drained by the timekeeper");
    }

    @Test
    void anEntryReportedGoneStaysGoneForReadsOnTheCachedTick() {
        // Reads use the timekeeper's cached tick, which runs slightly behind the real
        // clock; writes decide with the real clock. setTtl and getTtl used to report an
        // expired entry as gone but leave it, and a following get still returned it.
        var f = factory(FactoryConfig.TimekeeperMode.MANUAL, true);
        Cache<String,Integer> c = f.getCache("c");
        var expired = new java.util.concurrent.atomic.AtomicInteger();
        c.addMapListener(new MapListener<>() {
            public void entryDeleted(MapEvent<String,Integer> e) { if (e.isExpired()) expired.incrementAndGet(); }
        });
        c.put("a", 1, Duration.ofSeconds(1));               // deadline: tick 5, starts at 4 ticks
        c.put("b", 2, Duration.ofSeconds(1));
        ticker.advance(4 * TICK - 5_000_000);               // the timekeeper runs just before it
        f.runTimekeeper();
        ticker.advance(10_000_000);                         // real time crosses it; cached tick not yet
        assertFalse(c.setTtl("a", Duration.ofMinutes(5)), "a has expired by the real clock");
        assertNull(c.get("a"), "setTtl reported a gone: get must agree");
        assertEquals(1, expired.get(), "setTtl removes the expired entry and reports it once");
        var ttl = c.getTtl("b");
        assertEquals(ttl != null, c.get("b") != null, "getTtl and get must agree");
        f.runTimekeeper();                                  // the cached tick catches up
        assertNull(c.getTtl("b"));
        assertNull(c.get("b"));
    }

    @Test
    void timekeeperDoesNotTakeOnADestroyedCache() {
        // A stale reference to a destroyed cache still works as a detached map. Its
        // first TTL write creates its expiry index, which must not put it back on the
        // factory's timekeeper list: it would stay there, drained, until close().
        var f = factory(FactoryConfig.TimekeeperMode.MANUAL, false);   // no caller drains
        Cache<String,Integer> stale = f.getCache("untimed");
        Cache<String,Integer> timed = f.getCache("timed", ttl(Duration.ofSeconds(1)));
        Cache<String,Integer> live = f.getCache("live", ttl(Duration.ofSeconds(1)));
        stale.put("a", 1);                              // no TTL: no index yet
        timed.put("b", 2);                              // has an index: on the list
        live.put("c", 3);
        f.destroyCache("untimed");
        f.destroyCache("timed");
        stale.put("d", 4, Duration.ofSeconds(1));       // first TTL write, after the destroy
        timed.put("e", 5);
        ticker.advance(Duration.ofSeconds(3));
        f.runTimekeeper();
        assertEquals(1, live.expiryStats().expiredCount(), "the timekeeper ran");
        assertEquals(0, stale.expiryStats().drainRuns(), "destroyed cache rejoined the timekeeper");
        assertEquals(0, timed.expiryStats().drainRuns(), "destroyed cache still on the timekeeper");
    }

    @Test
    @Timeout(60)
    void destroyRacingTheFirstTtlWriteLeavesNothingOnTheTimekeeper() throws Exception {
        // Either order of "first TTL write" and "destroy" must end with the cache off
        // the timekeeper's list (a smoke test of the interleavings; the argument for
        // the narrow window is in CacheFactory.addTimed).
        var f = factory(FactoryConfig.TimekeeperMode.MANUAL, false);
        List<Cache<String,Integer>> destroyed = new ArrayList<>();
        try (var pool = Executors.newFixedThreadPool(2)) {
            for (var round = 0; round < 1000; round++) {
                var name = "r" + round;
                Cache<String,Integer> c = f.getCache(name);
                var start = new CountDownLatch(1);
                var write = pool.submit(() -> { start.await(); c.put("k", 1, Duration.ofSeconds(1)); return null; });
                var destroy = pool.submit(() -> { start.await(); f.destroyCache(name); return null; });
                start.countDown();
                write.get();
                destroy.get();
                destroyed.add(c);
            }
        }
        ticker.advance(Duration.ofSeconds(3));
        f.runTimekeeper();
        for (var c : destroyed)
            assertEquals(0, c.expiryStats().drainRuns(), c.name() + " stayed on the timekeeper");
    }

    @Test
    void timekeeperLoopsUntilBacklogIsGone() {
        var f = manual();
        Cache<String,Integer> c = f.getCache("c", CacheConfig.<String,Integer>builder()
            .defaultTtl(Duration.ofSeconds(1)).drainNodeBudget(100).build());
        for (var i = 0; i < 1000; i++) c.put("k" + i, i);
        f.runTimekeeper();
        ticker.advance(Duration.ofSeconds(2));
        var passes = 0;
        while (f.runTimekeeper()) passes++;
        assertTrue(passes >= 9, "budget of 100 per pass: " + passes);
        assertEquals(1000, c.expiryStats().expiredCount());
    }

    @Test
    void offModeBehavesLikeAStandaloneMap() {
        var f = factory(FactoryConfig.TimekeeperMode.OFF, true);
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofSeconds(1)));
        c.put("k", 1);
        ticker.advance(Duration.ofSeconds(2));
        assertNull(c.get("k"));                               // real clock on reads
        assertThrows(IllegalStateException.class, f::runTimekeeper);
    }

    @Test
    void cachesOfOneFactoryShareTheTickScale() {
        var f = manual();
        Cache<String,Integer> early = f.getCache("early", ttl(Duration.ofSeconds(1)));
        ticker.advance(Duration.ofHours(1));
        Cache<String,Integer> late = f.getCache("late", ttl(Duration.ofSeconds(1)));
        early.put("k", 1);
        late.put("k", 1);
        ticker.advance(Duration.ofSeconds(2));
        f.runTimekeeper();
        assertEquals(1, early.expiryStats().expiredCount());
        assertEquals(1, late.expiryStats().expiredCount());
    }

    // ---- timekeeper thread (real time)

    @Test
    @Timeout(10)
    void idleCacheGetsTimelyExpiryEventsFromTheThread() throws Exception {
        var f = CacheFactory.create(FactoryConfig.builder().name("live").build());
        opened.add(f);
        Cache<String,Integer> c = f.getCache("c", ttl(Duration.ofMillis(300)));
        var expired = new CountDownLatch(1);
        var thread = new AtomicReference<String>();
        c.addMapListener(new MapListener<>() {
            public void entryDeleted(MapEvent<String,Integer> e) {
                if (e.isExpired()) {
                    thread.set(Thread.currentThread().getName());
                    expired.countDown();
                }
            }
        });
        var start = System.nanoTime();
        c.put("k", 1);
        // no further calls on the cache: only the timekeeper can remove it
        assertTrue(expired.await(5, TimeUnit.SECONDS));
        var ms = (System.nanoTime() - start) / 1_000_000;
        assertTrue(ms >= 300, "never early: " + ms);
        assertTrue(ms < 300 + 2 * 268 + 500, "about one tick late at most: " + ms);
        assertEquals("live-timekeeper", thread.get());
        assertEquals(0, c.mappingCount());
    }

    @Test
    @Timeout(30)
    void timekeeperThreadRacingWritersKeepsEventsExact() throws Exception {
        var f = CacheFactory.create(FactoryConfig.builder().name("race").build());
        opened.add(f);
        Cache<Integer,Integer> c = f.getCache("c",
            CacheConfig.<Integer,Integer>builder().defaultTtl(Duration.ofMillis(400)).build());
        java.util.Map<Integer,Integer> model = new java.util.concurrent.ConcurrentHashMap<>();
        List<String> violations = Collections.synchronizedList(new ArrayList<>());
        var byTimekeeper = new java.util.concurrent.atomic.AtomicInteger();
        c.addMapListener(new MapListener<>() {
            public void entryInserted(MapEvent<Integer,Integer> e) {
                if (model.putIfAbsent(e.getKey(), e.getNewValue()) != null) violations.add("ins " + e);
            }
            public void entryUpdated(MapEvent<Integer,Integer> e) {
                if (!model.replace(e.getKey(), e.getOldValue(), e.getNewValue())) violations.add("upd " + e);
            }
            public void entryDeleted(MapEvent<Integer,Integer> e) {
                if (!model.remove(e.getKey(), e.getOldValue())) violations.add("del " + e);
                if (e.isExpired() && Thread.currentThread().getName().equals("race-timekeeper"))
                    byTimekeeper.incrementAndGet();
            }
        }, false, Delivery.SYNC_UNDER_LOCK);

        int threads = 4, keys = 500;
        var end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        List<Thread> ts = new ArrayList<>();
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
        for (var t = 0; t < threads; t++) {
            var th = new Thread(() -> {
                try {
                    var r = java.util.concurrent.ThreadLocalRandom.current();
                    while (System.nanoTime() < end) {
                        int k = r.nextInt(keys), v = r.nextInt(100);
                        switch (r.nextInt(6)) {
                            case 0 -> c.put(k, v);
                            case 1 -> c.put(k, v, Duration.ofMillis(r.nextInt(1, 600)));
                            case 2 -> c.remove(k);
                            case 3 -> c.merge(k, 1, (a, b) -> a % 9 == 0 ? null : a + b);
                            case 4 -> c.computeIfAbsent(k, x -> v);
                            default -> c.get(k);
                        }
                    }
                } catch (Throwable e) {
                    errors.add(e);
                }
            });
            ts.add(th);
            th.start();
        }
        for (var th : ts) th.join();
        assertEquals(List.of(), errors);
        // with no further calls, the timekeeper alone must expire everything left
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (c.mappingCount() > 0 && System.nanoTime() < deadline)
            Thread.sleep(50);
        assertEquals(0, c.mappingCount());
        assertEquals(java.util.Map.of(), model);
        assertEquals(List.of(), violations.subList(0, Math.min(5, violations.size())));
        assertTrue(byTimekeeper.get() > 0, "the timekeeper thread expired entries");
    }
}
